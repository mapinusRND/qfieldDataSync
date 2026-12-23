import time
import os
import json
import uuid
import shutil
import tempfile
import xml.etree.ElementTree as ET
import geopandas as gpd
import pandas as pd
import psycopg2
import psycopg2.extras
from sqlalchemy import create_engine, text
from datetime import datetime
from qfieldcloud_sdk import sdk
from shapely.wkb import dumps as wkb_dumps
from shapely.wkb import loads as wkb_loads
from shapely.ops import transform as shapely_transform
from pyproj import Transformer
from psycopg2.extras import execute_batch

# ========== 외부 모듈 로드: Speech-To-Text (STT) ==========
# 'disaster2convert' 모듈은 현장에서 녹음된 음성 파일을 텍스트로 변환하는 데 사용됩니다.
try:
    import disaster2convert as dc
except ImportError:
    dc = None
    print("⚠️ disaster2convert 모듈을 찾을 수 없습니다. STT 기능이 제외됩니다.")

# ========== 1. 설정 (Configuration) ==========
# QFieldCloud 서버 접속 정보 (API Endpoint 및 관리자 계정)
URL = "https://qfield.mapinus.com/api/v1/"
USERNAME = "admin"
PASSWORD = "mapinus098!"

# [운영 DB] 212 서버: QFieldCloud 프레임워크 자체의 메타데이터(프로젝트 목록, 유저, 권한)가 들어있는 DB
QFC_DB_HOST = "10.10.10.212"
QFC_DB_PORT = 5433
QFC_DB_NAME = "qfieldcloud_db"
QFC_DB_USER = "root"
QFC_DB_PASS = "1q2w3e4r"

# [저장 및 분석 DB] 215 서버: 가공된 GIS 데이터와 STT 결과물이 최종적으로 적재될 대상 DB (PostGIS 환경)
DB_HOST = "10.10.10.215"
DB_PORT = 5432
DB_NAME = "rnddb"
DB_USER = "postgres"
DB_PASS = "1q2w3e4r"
DB_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
AUDIO_FILE_CACHE = {}
# ========== 기타 경로 및 환경 설정 ==========
# 실행 환경(로컬 vs 도커)에 따라 파일 저장 경로를 동적으로 설정합니다.
# 로컬 개발 시에는 D 드라이브를, 도커 배포 시에는 /app 내부 경로를 사용합니다.
ENV = os.getenv('FLASK_ENV', 'local')
if ENV == 'local':
    BASE_OUTPUT_DIR = "D:/work/qfield"
else:
    BASE_OUTPUT_DIR = "/app/webfiles/qfield"

TARGET_SCHEMA = "qfield"         # 215 DB 내에서 분석 완료된 데이터를 관리할 전용 스키마 명칭
CHECK_INTERVAL = 30              # 새로운 데이터(Job)가 있는지 체크하는 루프 주기 (초 단위)
WEB_SYNC_CLIENT_ID = str(uuid.uuid4())  # 웹→앱 delta 전송 시 QFieldCloud가 요구하는 clientId

# [기준 정보 테이블] 215 서버의 disaster.qfield_info 테이블:
# 수집된 데이터가 '화재', '침수' 등 어떤 타입인지 컬럼 구성을 통해 판별하기 위한 딕셔너리형 기준 정보
QFIELD_INFO_SCHEMA = "qfield"
QFIELD_INFO_TABLE = "qfield_info"

# 디렉토리 초기화: 데이터를 다운로드할 기본 경로가 없으면 생성합니다.
if not os.path.exists(BASE_OUTPUT_DIR):
    os.makedirs(BASE_OUTPUT_DIR, exist_ok=True)
    print(f"📂 [경로 생성] {BASE_OUTPUT_DIR}")

# ---------- SDK 및 DB 연결 관련 함수 ----------
def build_audio_cache(project_path):
    cache = {}
    for root, _, files in os.walk(project_path):
        for f in files:
            cache[f] = os.path.join(root, f)
    return cache

def login_client():
    """
    QFieldCloud API에 로그인하여 인증된 세션(Client)을 생성합니다.
    SDK를 통해 프로젝트 리스트 조회, 파일 다운로드, 작업(Job) 상태 확인 등을 수행합니다.
    실패 시 None을 반환하며, 이후 메인 루프에서 재시도하게 됩니다.
    """
    try:
        new_client = sdk.Client(url=URL)
        new_client.login(username=USERNAME, password=PASSWORD)
        return new_client
    except Exception as e:
        print(f"❌ QFieldCloud 로그인 실패: {e}")
        return None

# 전역 SDK 클라이언트 초기화
client = login_client()

# SQLAlchemy 엔진: 데이터베이스 연결 풀링을 통해 대량의 INSERT/UPDATE 작업 시 안정성을 확보합니다.
# pool_pre_ping은 끊긴 연결을 자동으로 감지하여 재연결하는 역할을 합니다.
db_engine = create_engine(DB_URL, pool_pre_ping=True, pool_recycle=600)

def get_pg_conn():
    """최종 데이터 적재 및 조회용(215 서버) psycopg2 커넥션 생성 (Raw SQL 처리용)"""
    return psycopg2.connect(host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASS)

def get_qfc_db_conn():
    """운영 메타데이터 조회용(212 서버) psycopg2 커넥션 생성 (사용자 및 프로젝트 정보 확인용)"""
    return psycopg2.connect(host=QFC_DB_HOST, port=QFC_DB_PORT, dbname=QFC_DB_NAME, user=QFC_DB_USER, password=QFC_DB_PASS)

# 프로그램 시작 시 215 서버에 데이터 저장용 스키마(qfield)가 없다면 미리 생성합니다.
with db_engine.begin() as conn:
    conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA}"))
    conn.execute(text(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.qfield_data_manage (
            seq SERIAL PRIMARY KEY,
            id TEXT,
            name TEXT,
            gpkg_name TEXT,
            table_name TEXT,
            owner TEXT,
            qfield_type TEXT,
            layer_name TEXT,
            use_yn CHAR(1) DEFAULT 'y',
            reg_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            update_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT unique_gpkg_per_project UNIQUE (id, gpkg_name)
        )
    """))
    conn.execute(text(f"""
        ALTER TABLE {TARGET_SCHEMA}.qfield_data_manage
        ADD COLUMN IF NOT EXISTS use_yn CHAR(1) DEFAULT 'y'
    """))
    conn.execute(text(f"""
        ALTER TABLE {TARGET_SCHEMA}.qfield_data_manage
        ADD COLUMN IF NOT EXISTS layer_name TEXT
    """))
    conn.execute(text(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.qfield_total_seq_registry (
            source_table TEXT NOT NULL,
            origin_seq INTEGER NOT NULL,
            qfield_type TEXT NOT NULL,
            view_seq INTEGER NOT NULL,
            total_seq TEXT NOT NULL,
            assigned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (source_table, origin_seq),
            UNIQUE (total_seq),
            UNIQUE (qfield_type, view_seq)
        )
    """))

# ---------- qfield_info (기준 정보) 관리 함수 ----------
def get_qfield_info_column_lists():
    """
    disaster.qfield_info 테이블에서 '재난타입별 필수 컬럼 리스트'를 읽어옵니다.
    반환값 예시: {'rain': ['depth', 'time'], 'fire': ['cause', 'size']}
    이 정보는 다운로드된 GPKG 파일이 어떤 종류의 재난 데이터인지 분류하는 기준이 됩니다.
    """
    result = {}
    conn = None
    try:
        conn = get_pg_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
        query = f"SELECT qfield_type, column_list FROM {QFIELD_INFO_SCHEMA}.{QFIELD_INFO_TABLE}"
        cur.execute(query)
        rows = cur.fetchall()
        for row in rows:
            qfield_type = row['qfield_type']
            raw_list = row['column_list']

            # DB의 컬럼 리스트 데이터 형식(PostgreSQL 배열 {} 또는 문자열 ,)에 따른 파싱 처리
            if isinstance(raw_list, list):
                col_list = raw_list
            elif isinstance(raw_list, str):
                cleaned = raw_list.strip()
                if cleaned.startswith('{') and cleaned.endswith('}'):
                    inner = cleaned[1:-1]
                    col_list = [c.strip().strip('"') for c in inner.split(',') if c.strip()]
                else:
                    col_list = [c.strip() for c in cleaned.split(',') if c.strip()]
            else:
                col_list = []

            result[qfield_type] = col_list
            print(f"    📋 [qfield_info 로드] type='{qfield_type}' → columns={col_list}")

        print(f"    ✅ [qfield_info] 총 {len(result)}개 타입 로드 완료")
    except Exception as e:
        print(f"    ❌ [qfield_info 조회 실패] {e}")
    finally:
        if conn:
            conn.close()
    return result


def find_matching_qfield_type(gpkg_columns, qfield_info_map):
    """
    현재 분석 중인 GPKG 레이어의 컬럼 목록과 DB 기준 정보(qfield_info)를 비교합니다.
    GPKG 레이어가 특정 재난 타입의 '필수 컬럼'들을 모두 포함하고 있다면 해당 타입으로 간주합니다.
    이를 통해 데이터의 정체성(예: 강우 조사 데이터인지 화재 조사 데이터인지)을 식별합니다.
    """
    gpkg_col_set = set(c.lower() for c in gpkg_columns)

    for qfield_type, col_list in qfield_info_map.items():
        required_cols = set(c.lower() for c in col_list)
        if not required_cols:
            continue
        # 기준 정보에 정의된 컬럼들이 실제 파일 내 컬럼의 부분집합(subset)인지 확인
        if required_cols.issubset(gpkg_col_set):
            return qfield_type, col_list

    return None, None


# ---------- 권한 및 데이터 저장 함수 ----------

def grant_admin_permission_via_db(project_id):
    """
    QFieldCloud 서비스 내에서 특정 유저가 프로젝트 접근 권한이 없을 경우 다운로드가 실패합니다.
    이를 방지하기 위해 212 운영 DB의 협업자 테이블에 'admin' 계정의 관리자 권한을 강제로 삽입(UPSERT)합니다.
    API를 통한 권한 설정이 실패할 경우를 대비한 하이패스 로직입니다.
    """
    conn = None
    try:
        conn = get_qfc_db_conn()
        cur = conn.cursor()
        # admin 유저의 내부 고유 ID(UUID/Integer) 조회
        cur.execute("SELECT id FROM public.core_user WHERE username = %s", (USERNAME,))
        admin_res = cur.fetchone()
        if admin_res:
            admin_id = admin_res[0]
            # 협업자 테이블에 admin 권한 데이터 삽입 (이미 존재 시 무시)
            query = """
                INSERT INTO public.core_projectcollaborator
                (project_id, collaborator_id, role, created_at, updated_at, created_by_id, updated_by_id, is_incognito)
                VALUES (%s, %s, 'admin', NOW(), NOW(), %s, %s, false)
                ON CONFLICT (project_id, collaborator_id) DO NOTHING
            """
            cur.execute(query, (project_id, admin_id, admin_id, admin_id))
            conn.commit()
    except Exception as e:
        print(f"    ⚠️ 권한 부여 중 에러: {e}")
    finally:
        if conn:
            conn.close()


# ============================
# 증분 동기화 보조 함수
# ============================
SYNC_META_COLS = {
    'seq', 'fid', 'platform_type', 'use_yn', 'update_at', 'synced_at',
    'sync_snapshot', 'owner', 'reg_date'
}


def _normalize_compare_value(val):
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(val, datetime):
        return val.strftime('%Y-%m-%d %H:%M:%S')
    if isinstance(val, str):
        text_val = val.strip()
        return text_val if text_val else None
    return str(val)


def _geom_to_wkb(geom):
    if geom is None:
        return None
    try:
        if pd.isna(geom):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(geom, memoryview):
        geom = bytes(geom)
    if isinstance(geom, str):
        text_geom = geom.strip()
        if not text_geom:
            return None
        try:
            geom = wkb_loads(text_geom, hex=True)
        except Exception:
            try:
                from shapely import wkt as shapely_wkt
                geom = shapely_wkt.loads(text_geom)
            except Exception:
                return None
    elif isinstance(geom, (bytes, bytearray)):
        try:
            geom = wkb_loads(bytes(geom))
        except Exception:
            try:
                geom = wkb_loads(bytes(geom), hex=True)
            except Exception:
                return None
    if geom is None or isinstance(geom, str) or getattr(geom, 'is_empty', False):
        return None
    return geom


def _geom_signature(geom):
    geom = _geom_to_wkb(geom)
    if geom is None or not hasattr(geom, 'wkb_hex'):
        return None
    return geom.wkb_hex


def _row_snapshot(row_dict, survey_cols, geom_col=None):
    snap = {}
    for col in survey_cols:
        snap[col] = _normalize_compare_value(row_dict.get(col))
    if geom_col:
        snap['__geometry__'] = _geom_signature(row_dict.get(geom_col))
    return snap


def _snapshot_equals(left, right):
    if not left or not right:
        return False
    keys = set(left.keys()) | set(right.keys())
    for key in keys:
        if _normalize_compare_value(left.get(key)) != _normalize_compare_value(right.get(key)):
            return False
    return True


def _refresh_sync_snapshot(cur, schema, table_name, seq, snapshot, fid=None):
    """웹 수정이 앱에 반영된 뒤 스냅샷을 현재 값으로 맞춰 재감지를 막습니다."""
    if fid is None:
        cur.execute(
            f'UPDATE {schema}."{table_name}" SET synced_at = %s, sync_snapshot = %s::jsonb WHERE seq = %s',
            (datetime.now(), json.dumps(snapshot, ensure_ascii=False), seq)
        )
        return
    cur.execute(
        f'UPDATE {schema}."{table_name}" SET fid = %s, synced_at = %s, sync_snapshot = %s::jsonb WHERE seq = %s',
        (fid, datetime.now(), json.dumps(snapshot, ensure_ascii=False), seq)
    )


def ensure_feature_table(cur, schema, table_name, final_cols, d_date_cols, geom_col):
    cur.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
    """, (schema, table_name))
    existing_cols = {r[0] for r in cur.fetchall()}

    if not existing_cols:
        col_defs = [
            'seq SERIAL PRIMARY KEY',
            'fid INTEGER',
            'platform_type SMALLINT DEFAULT 1'
        ]
        for col in final_cols:
            if col.lower() in {c.lower() for c in d_date_cols}:
                col_defs.append(f'"{col}" TIMESTAMP')
            else:
                col_defs.append(f'"{col}" TEXT')
        col_defs.extend([
            "use_yn CHAR(1) DEFAULT 'y'",
            "update_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
            "synced_at TIMESTAMP",
            "sync_snapshot JSONB"
        ])
        if geom_col:
            col_defs.append(f'"{geom_col}" GEOMETRY(Geometry, 3857)')
        cur.execute(f'CREATE TABLE {schema}."{table_name}" ({", ".join(col_defs)})')
        if geom_col:
            index_name = f"idx_{table_name}_{geom_col}"
            cur.execute(f'''
                CREATE INDEX "{index_name}"
                ON {schema}."{table_name}"
                USING GIST ("{geom_col}")
            ''')
            print(f"        🗂️ [인덱스 생성] {index_name}")
    else:
        for col in final_cols:
            if col not in existing_cols:
                col_type = 'TIMESTAMP' if col.lower() in {c.lower() for c in d_date_cols} else 'TEXT'
                cur.execute(f'ALTER TABLE {schema}."{table_name}" ADD COLUMN IF NOT EXISTS "{col}" {col_type}')
        if geom_col and geom_col not in existing_cols:
            cur.execute(
                f'ALTER TABLE {schema}."{table_name}" ADD COLUMN IF NOT EXISTS "{geom_col}" GEOMETRY(Geometry, 3857)'
            )

    cur.execute(f'ALTER TABLE {schema}."{table_name}" ADD COLUMN IF NOT EXISTS fid INTEGER')
    cur.execute(f'ALTER TABLE {schema}."{table_name}" ADD COLUMN IF NOT EXISTS update_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP')
    cur.execute(f'ALTER TABLE {schema}."{table_name}" ADD COLUMN IF NOT EXISTS synced_at TIMESTAMP')
    cur.execute(f'ALTER TABLE {schema}."{table_name}" ADD COLUMN IF NOT EXISTS sync_snapshot JSONB')
    cur.execute(f'''
        CREATE UNIQUE INDEX IF NOT EXISTS "ux_{table_name}_fid"
        ON {schema}."{table_name}" (fid)
        WHERE fid IS NOT NULL
    ''')


def _build_feature_values(row_dict, final_cols, d_date_cols, audio_cache, geom_col):
    values = {}
    for col in final_cols:
        if col.endswith('_txt'):
            origin = col[:-4]
            file = row_dict.get(origin)
            stt_val = ""
            if isinstance(file, str) and file.strip():
                filename = os.path.basename(file)
                path = audio_cache.get(filename)
                if path and dc:
                    try:
                        stt_val = dc.read_audio(path)
                    except Exception:
                        pass
            values[col] = stt_val
        elif col.lower() in {c.lower() for c in d_date_cols}:
            values[col] = _parse_timestamp(row_dict.get(col))
        else:
            val = row_dict.get(col)
            values[col] = None if pd.isna(val) else val
        geom_wkb = None
    if geom_col:
        geom = _geom_to_wkb(row_dict.get(geom_col))
        geom_wkb = wkb_dumps(geom, hex=True, srid=3857) if geom is not None else None
    return values, geom_wkb


def save_gdf_direct(gdf, table_name, schema, project_path, owner_name, allowed_columns=None):
    """
    테이블을 유지한 채 GPKG fid 기준으로 INSERT/UPDATE 합니다.
    웹에서 수정한 행은 앱 값으로 덮어쓰지 않고, 이후 역동기화에서 앱으로 올립니다.
    """
    print(f"        💾 [DB 증분 저장 시작] 테이블: {table_name}")

    conn = None
    try:
        conn = get_pg_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)

        is_geo = isinstance(gdf, gpd.GeoDataFrame) and gdf.geometry is not None
        geom_col = gdf.geometry.name if is_geo else None

        if allowed_columns:
            allowed_lower = set(c.lower() for c in allowed_columns)
            source_cols = [c for c in gdf.columns if c not in ('fid', geom_col) and c.lower() in allowed_lower]
        else:
            source_cols = [c for c in gdf.columns if c not in ('fid', geom_col)]

        final_cols = []
        for c in source_cols:
            final_cols.append(c)
            if 'record' in c.lower():
                final_cols.append(c + '_txt')

        d_date_cols = set(c for c in final_cols if c.lower().endswith('d_date'))
        survey_cols = [c for c in final_cols if not c.endswith('_txt')]

        ensure_feature_table(cur, schema, table_name, final_cols, d_date_cols, geom_col)
        audio_cache = build_audio_cache(project_path)

        cur.execute(f'SELECT * FROM {schema}."{table_name}"')
        existing_rows = cur.fetchall()
        by_fid = {}
        unmatched = []
        for row in existing_rows:
            if row['fid'] is not None:
                by_fid[int(row['fid'])] = row
            else:
                unmatched.append(row)

        current_fids = []
        inserted = updated = preserved = 0

        for rec in gdf.itertuples(index=False):
            row_dict = rec._asdict()
            fid = row_dict.get('fid')
            if fid is None or (isinstance(fid, float) and pd.isna(fid)):
                continue
            fid = int(fid)
            current_fids.append(fid)

            values, geom_wkb = _build_feature_values(row_dict, final_cols, d_date_cols, audio_cache, geom_col)
            app_snapshot = _row_snapshot(
                {**values, geom_col: row_dict.get(geom_col)} if geom_col else values,
                survey_cols,
                geom_col
            )

            db_row = by_fid.get(fid)
            if db_row is None and unmatched:
                # 기존 DROP 재적재 테이블은 fid가 없으므로 geometry로 한 번 맞춰 줍니다.
                match_idx = None
                app_sig = app_snapshot.get('__geometry__')
                for idx, candidate in enumerate(unmatched):
                    if geom_col and app_sig and _geom_signature(candidate.get(geom_col)) == app_sig:
                        match_idx = idx
                        break
                if match_idx is None and len(unmatched) == 1 and len(gdf) == 1:
                    match_idx = 0
                if match_idx is not None:
                    db_row = unmatched.pop(match_idx)

            if db_row is None:
                insert_cols = ['fid', 'platform_type'] + final_cols + ['use_yn', 'update_at', 'synced_at', 'sync_snapshot']
                insert_vals = [fid, 1]
                placeholders = ['%s', '%s']
                for col in final_cols:
                    insert_vals.append(values[col])
                    placeholders.append('%s::timestamp' if col in d_date_cols else '%s')
                insert_vals.extend(['y', datetime.now(), datetime.now(), json.dumps(app_snapshot, ensure_ascii=False)])
                placeholders.extend(['%s', '%s', '%s', '%s::jsonb'])
                if geom_col:
                    insert_cols.append(geom_col)
                    insert_vals.append(geom_wkb)
                    placeholders.append('%s::geometry')
                sql = f'''
                    INSERT INTO {schema}."{table_name}"
                    ({", ".join([f'"{c}"' for c in insert_cols])})
                    VALUES ({", ".join(placeholders)})
                '''
                cur.execute(sql, insert_vals)
                inserted += 1
                continue

            db_snapshot = _row_snapshot(dict(db_row), survey_cols, geom_col)
            stored_snapshot = db_row.get('sync_snapshot')
            if isinstance(stored_snapshot, str):
                stored_snapshot = json.loads(stored_snapshot)
            web_dirty = bool(stored_snapshot) and not _snapshot_equals(db_snapshot, stored_snapshot)
            app_changed = (not stored_snapshot) or (not _snapshot_equals(app_snapshot, stored_snapshot))

            # 웹 수정이 이미 앱에 반영되어 DB와 GPKG가 같으면 스냅샷만 갱신합니다.
            if web_dirty and _snapshot_equals(db_snapshot, app_snapshot):
                _refresh_sync_snapshot(cur, schema, table_name, db_row['seq'], db_snapshot, fid)
                updated += 1
                continue

            # 웹만 수정된 행은 앱 값으로 덮지 않습니다.
            if web_dirty and not app_changed:
                cur.execute(
                    f'UPDATE {schema}."{table_name}" SET fid = %s WHERE seq = %s',
                    (fid, db_row['seq'])
                )
                preserved += 1
                continue

            # 양쪽이 모두 바뀌면 웹 수정 시각이 더 늦을 때 웹 값을 유지합니다.
            if web_dirty and app_changed:
                web_time = db_row.get('update_at')
                synced_time = db_row.get('synced_at')
                if web_time and synced_time and web_time > synced_time:
                    cur.execute(
                        f'UPDATE {schema}."{table_name}" SET fid = %s WHERE seq = %s',
                        (fid, db_row['seq'])
                    )
                    preserved += 1
                    continue

            set_parts = ['fid = %s', "use_yn = 'y'", 'update_at = %s', 'synced_at = %s', 'sync_snapshot = %s::jsonb']
            update_vals = [fid, datetime.now(), datetime.now(), json.dumps(app_snapshot, ensure_ascii=False)]
            for col in final_cols:
                if col.endswith('_txt') and not values[col] and db_row.get(col):
                    continue
                set_parts.append(f'"{col}" = %s' + ('::timestamp' if col in d_date_cols else ''))
                update_vals.append(values[col])
            if geom_col:
                set_parts.append(f'"{geom_col}" = %s::geometry')
                update_vals.append(geom_wkb)
            update_vals.append(db_row['seq'])
            cur.execute(
                f'UPDATE {schema}."{table_name}" SET {", ".join(set_parts)} WHERE seq = %s',
                update_vals
            )
            updated += 1

        if current_fids:
            cur.execute(
                f'''
                UPDATE {schema}."{table_name}"
                SET use_yn = 'n', update_at = %s, synced_at = %s
                WHERE use_yn = 'y' AND fid IS NOT NULL AND fid <> ALL(%s)
                ''',
                (datetime.now(), datetime.now(), current_fids)
            )
        elif existing_rows:
            cur.execute(
                f'''
                UPDATE {schema}."{table_name}"
                SET use_yn = 'n', update_at = %s, synced_at = %s
                WHERE use_yn = 'y'
                ''',
                (datetime.now(), datetime.now())
            )

        conn.commit()
        print(f"        ✅ [DB 증분 저장 성공] {table_name} insert={inserted}, update={updated}, keep_web={preserved}")

    except Exception as e:
        if conn:
            conn.rollback()
        print(f"        ❌ [DB 저장 실패] {e}")
        import traceback
        traceback.print_exc()
    finally:
        if conn:
            cur.close()
            conn.close()


# ---------- GPKG 분석 및 워크플로우 제어 함수 ----------

def process_gpkg_to_db(project_id, project_path, project_name, owner):
    """
    다운로드된 프로젝트 폴더 내의 모든 .gpkg 파일을 스캔하여 분석 및 적재를 수행합니다.
    """
    print(f"    🔍 [분석 시작] {project_name}")
    short_id = project_id[:13]
    now = datetime.now()
    clean_owner = owner.lower().replace(' ', '_').replace('-', '_')

    qfield_info_map = get_qfield_info_column_lists()
    if not qfield_info_map:
        return False

    # ✅ qfield_data_manage에 use_yn 컬럼 추가 (소프트 삭제 상태 관리용)
    with db_engine.connect() as conn:
        conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.qfield_data_manage (
                seq SERIAL PRIMARY KEY,
                id TEXT,
                name TEXT,
                gpkg_name TEXT,
                table_name TEXT,
                owner TEXT,
                qfield_type TEXT,
                use_yn CHAR(1) DEFAULT 'y',
                reg_date TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                update_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT unique_gpkg_per_project UNIQUE (id, gpkg_name)
            )
        """))
        # ✅ 기존 테이블에 use_yn 컬럼이 없을 경우 대비 (ALTER로 안전하게 추가)
        conn.execute(text(f"""
            ALTER TABLE {TARGET_SCHEMA}.qfield_data_manage
            ADD COLUMN IF NOT EXISTS use_yn CHAR(1) DEFAULT 'y'
        """))
        conn.execute(text(f"""
            ALTER TABLE {TARGET_SCHEMA}.qfield_data_manage
            ADD COLUMN IF NOT EXISTS layer_name TEXT
        """))
        conn.commit()

    any_updated, global_table_index = False, 1
    if not os.path.exists(project_path): return False

    existing_tables = {}
    with db_engine.connect() as conn:
        rows = conn.execute(text(f"""
            SELECT gpkg_name, table_name
            FROM {TARGET_SCHEMA}.qfield_data_manage
            WHERE id = :pid
        """), {"pid": project_id}).fetchall()
        for gpkg_name, table_name in rows:
            existing_tables[gpkg_name] = table_name
            try:
                suffix = int(str(table_name).rsplit('_', 1)[-1])
                global_table_index = max(global_table_index, suffix + 1)
            except ValueError:
                pass

    files = [f for f in os.listdir(project_path) if f.endswith(".gpkg")]

    for file in files:
        gpkg_path = os.path.join(project_path, file)
        file_stem = os.path.splitext(file)[0]

        try:
            import fiona
            layers = fiona.listlayers(gpkg_path)
            for layer_name in layers:
                if layer_name.lower() in ['layer_styles', 'geopackage_contents', 'gpkg_contents']:
                    continue

                gdf = gpd.read_file(gpkg_path, layer=layer_name, fid_as_index=True)
                gdf = gdf.reset_index()
                if 'fid' not in gdf.columns and gdf.index.name == 'fid':
                    gdf = gdf.reset_index()

                is_geo = (isinstance(gdf, gpd.GeoDataFrame) and gdf.geometry is not None)
                geom_col = gdf.geometry.name if is_geo else None
                gpkg_columns = [c for c in gdf.columns if c not in (geom_col, 'fid')]

                matched_type, matched_col_list = find_matching_qfield_type(gpkg_columns, qfield_info_map)

                if matched_type is None:
                    print(f"        ⏭️ [스킵] '{layer_name}' - 매칭 타입 없음")
                    continue

                # 빈 레이어는 기존 테이블이 있을 때만 삭제 반영을 위해 처리합니다.
                if gdf.empty and file_stem not in existing_tables:
                    print(f"        ⏭️ [스킵] '{layer_name}' - 빈 레이어")
                    continue

                print(f"        ✅ [매칭 성공] type='{matched_type}'")

                if is_geo:
                    gdf = gdf.to_crs(epsg=3857) if gdf.crs else gdf.set_crs(epsg=5186).to_crs(epsg=3857)

                table_name = existing_tables.get(file_stem)
                if not table_name:
                    table_name = f"{clean_owner}_{short_id}_{global_table_index}"
                    global_table_index += 1
                    existing_tables[file_stem] = table_name

                save_gdf_direct(gdf, table_name, TARGET_SCHEMA, project_path, owner, allowed_columns=matched_col_list)

                with db_engine.connect() as conn:
                    conn.execute(text(f"""
                        INSERT INTO {TARGET_SCHEMA}.qfield_data_manage
                            (id, name, gpkg_name, table_name, owner, qfield_type, layer_name, use_yn, reg_date, update_at)
                        VALUES
                            (:pid, :pname, :gname, :tname, :owner, :qtype, :lname, 'y', :now, :now)
                        ON CONFLICT (id, gpkg_name) DO UPDATE SET
                            name = EXCLUDED.name,
                            table_name = EXCLUDED.table_name,
                            owner = EXCLUDED.owner,
                            qfield_type = EXCLUDED.qfield_type,
                            layer_name = EXCLUDED.layer_name,
                            use_yn = 'y',                          -- ✅ 재등록 시 use_yn 복구
                            update_at = EXCLUDED.update_at
                    """), {
                        "pid": project_id, "pname": project_name, "gname": file_stem,
                        "tname": table_name, "owner": owner, "qtype": matched_type,
                        "lname": layer_name, "now": now
                    })
                    conn.commit()

                any_updated = True

        except Exception as e:
            print(f"        ⚠️ {file} 처리 중 에러: {e}")

    if any_updated:
        update_unified_view()

    return any_updated


def ensure_total_seq_registry(cur):
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.qfield_total_seq_registry (
            source_table TEXT NOT NULL,
            origin_seq INTEGER NOT NULL,
            qfield_type TEXT NOT NULL,
            view_seq INTEGER NOT NULL,
            total_seq TEXT NOT NULL,
            assigned_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (source_table, origin_seq),
            UNIQUE (total_seq),
            UNIQUE (qfield_type, view_seq)
        )
    """)


def _table_column_names(cur, table_name):
    cur.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (TARGET_SCHEMA, table_name))
    return [r[0] for r in cur.fetchall()]


def _facility_name_column(col_names):
    for col in col_names:
        if col.endswith('facilities_name'):
            return col
    return None


def freeze_current_total_seq(cur):
    """현재 뷰의 total_seq를 물리 행에 고정합니다. 이미 고정된 키는 바꾸지 않습니다."""
    ensure_total_seq_registry(cur)
    cur.execute(f"SELECT COUNT(*) FROM {TARGET_SCHEMA}.qfield_total_seq_registry")
    if cur.fetchone()[0] > 0:
        return True

    cur.execute("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.views
            WHERE table_schema = %s AND table_name = 'v_total_qfield_data'
        )
    """, (TARGET_SCHEMA,))
    if not cur.fetchone()[0]:
        return True

    cur.execute(f"""
        SELECT total_seq, original_seq, source_table, qfield_type, facilities_name, geometry
        FROM {TARGET_SCHEMA}.v_total_qfield_data
        ORDER BY qfield_type, original_seq
    """)
    view_rows = cur.fetchall()
    if not view_rows:
        return True

    unmatched = []
    for view_row in view_rows:
        table_name = view_row['source_table']
        col_names = _table_column_names(cur, table_name)
        if not col_names:
            unmatched.append(view_row['total_seq'])
            continue

        name_col = _facility_name_column(col_names)
        geom_col = 'geometry' if 'geometry' in col_names else None
        select_cols = ['seq']
        if name_col:
            select_cols.append(f'"{name_col}" AS facilities_name')
        if geom_col:
            select_cols.append(f'"{geom_col}" AS geometry')
        cur.execute(f'SELECT {", ".join(select_cols)} FROM {TARGET_SCHEMA}."{table_name}"')
        physical_rows = cur.fetchall()

        matched = None
        view_name = view_row.get('facilities_name')
        view_geom = _geom_signature(view_row.get('geometry'))
        name_matches = [
            row for row in physical_rows
            if name_col and row.get('facilities_name') == view_name
        ]
        if len(name_matches) == 1:
            matched = name_matches[0]
        else:
            geom_matches = [
                row for row in physical_rows
                if geom_col and view_geom and _geom_signature(row.get('geometry')) == view_geom
            ]
            if len(geom_matches) == 1:
                matched = geom_matches[0]
            elif len(physical_rows) == 1:
                matched = physical_rows[0]

        if matched is None:
            unmatched.append(view_row['total_seq'])
            continue

        cur.execute(f"""
            INSERT INTO {TARGET_SCHEMA}.qfield_total_seq_registry
                (source_table, origin_seq, qfield_type, view_seq, total_seq)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (source_table, origin_seq) DO NOTHING
        """, (
            table_name,
            int(matched['seq']),
            view_row['qfield_type'],
            int(view_row['original_seq']),
            view_row['total_seq']
        ))

    if unmatched:
        print(f"      ❌ [total_seq 고정 실패] 매칭되지 않은 키: {unmatched}")
        return False

    print(f"      🔒 [total_seq 고정] 현재 키 {len(view_rows)}건을 레지스트리에 저장")
    return True


def assign_missing_total_seq(cur):
    """레지스트리에 없는 신규 행에만 다음 번호를 부여합니다. 기존 키는 재사용하지 않습니다."""
    ensure_total_seq_registry(cur)
    cur.execute(f"""
        SELECT DISTINCT table_name, qfield_type
        FROM {TARGET_SCHEMA}.qfield_data_manage
        WHERE table_name IS NOT NULL AND qfield_type IS NOT NULL
        ORDER BY qfield_type, table_name
    """)
    manage_rows = cur.fetchall()

    next_seq = {}
    cur.execute(f"""
        SELECT qfield_type, COALESCE(MAX(view_seq), 0) AS max_seq
        FROM {TARGET_SCHEMA}.qfield_total_seq_registry
        GROUP BY qfield_type
    """)
    for row in cur.fetchall():
        next_seq[row['qfield_type']] = int(row['max_seq'])

    assigned = 0
    for manage in manage_rows:
        table_name = manage['table_name']
        q_type = manage['qfield_type']
        col_names = _table_column_names(cur, table_name)
        if 'seq' not in col_names:
            continue

        cur.execute(f"""
            SELECT d.seq
            FROM {TARGET_SCHEMA}."{table_name}" d
            LEFT JOIN {TARGET_SCHEMA}.qfield_total_seq_registry r
              ON r.source_table = %s AND r.origin_seq = d.seq
            WHERE r.origin_seq IS NULL
            ORDER BY d.seq
        """, (table_name,))
        for row in cur.fetchall():
            next_seq[q_type] = next_seq.get(q_type, 0) + 1
            view_seq = next_seq[q_type]
            total_seq = f"{q_type}_{view_seq}"
            cur.execute(f"""
                INSERT INTO {TARGET_SCHEMA}.qfield_total_seq_registry
                    (source_table, origin_seq, qfield_type, view_seq, total_seq)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (source_table, origin_seq) DO NOTHING
            """, (table_name, int(row['seq']), q_type, view_seq, total_seq))
            assigned += 1

    if assigned:
        print(f"      ➕ [total_seq 신규 부여] {assigned}건")
    return True


def prepare_stable_total_seq(cur):
    if not freeze_current_total_seq(cur):
        return False
    return assign_missing_total_seq(cur)


def update_unified_view():
    print(f"    📊 [개별 뷰 갱신 시작 (순번 생성 로직 적용)]")
    conn = None
    try:
        conn = get_pg_conn()
        conn.autocommit = True
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)

        if not prepare_stable_total_seq(cur):
            print("      ❌ [뷰 갱신 중단] total_seq 고정에 실패했습니다.")
            return

        cur.execute(f"""
            SELECT DISTINCT qfield_type 
            FROM {TARGET_SCHEMA}.qfield_data_manage 
            WHERE qfield_type IS NOT NULL
        """)
        types = [r['qfield_type'] for r in cur.fetchall()]

        if not types:
            return

        for q_type in types:
            cur.execute(f"""
                SELECT id, name, gpkg_name, table_name, reg_date
                FROM {TARGET_SCHEMA}.qfield_data_manage 
                WHERE qfield_type = %s
                ORDER BY reg_date ASC
            """, (q_type,))
            rows = cur.fetchall()

            view_parts = []
            all_data_cols = []
            table_metas = []

            for r in rows:
                t_name = r['table_name']
                reg_date_val = str(r['reg_date']) if r['reg_date'] else '1970-01-01'

                cur.execute(f"""
                    SELECT EXISTS (
                        SELECT 1 FROM information_schema.tables 
                        WHERE table_schema = %s AND table_name = %s
                    )
                """, (TARGET_SCHEMA, t_name))
                if not cur.fetchone()[0]:
                    continue

                cur.execute(f"""
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = %s AND table_name = %s
                      AND udt_name = 'geometry'
                    LIMIT 1
                """, (TARGET_SCHEMA, t_name))
                geom_row = cur.fetchone()
                geom_col_name = geom_row[0] if geom_row else None

                cur.execute(f"""
                    SELECT column_name 
                    FROM information_schema.columns 
                    WHERE table_schema = %s AND table_name = %s
                      AND column_name != 'seq'
                      AND column_name != 'fid'
                      AND column_name != 'update_at'
                      AND column_name != 'synced_at'
                      AND column_name != 'sync_snapshot'
                      AND udt_name != 'geometry'
                    ORDER BY ordinal_position
                """, (TARGET_SCHEMA, t_name))
                col_names = [col[0] for col in cur.fetchall()]
                for col_name in col_names:
                    if col_name not in all_data_cols:
                        all_data_cols.append(col_name)

                table_metas.append({
                    'row': r,
                    'table_name': t_name,
                    'reg_date_val': reg_date_val,
                    'geom_col_name': geom_col_name,
                    'col_names': col_names
                })

            for meta in table_metas:
                r = meta['row']
                t_name = meta['table_name']
                col_names = meta['col_names']
                geom_col_name = meta['geom_col_name']
                non_geom_cols = ", ".join(
                    [f'd."{c}"' if c in col_names else f'NULL AS "{c}"' for c in all_data_cols]
                )
                geom_part = f', d."{geom_col_name}"' if geom_col_name else ''
                part = (
                    f"SELECT "
                    f"d.seq AS origin_seq, "
                    f"'{meta['reg_date_val']}'::timestamp AS table_reg_date, "
                    f"'{r['id']}'::text AS manage_id, "
                    f"'{r['name']}'::text AS project_name, "
                    f"'{r['gpkg_name']}'::text AS source_gpkg, "
                    f"'{t_name}'::text AS source_table, "
                    f"'{q_type}'::text AS qfield_type, "
                    f"{non_geom_cols}, "
                    f"'{meta['reg_date_val']}'::timestamp AS added_at"
                    f"{geom_part} "
                    f"FROM {TARGET_SCHEMA}.\"{t_name}\" d"
                )
                view_parts.append(part)

            if view_parts:
                specific_view_name = f"{q_type}_v_qfield_data"
                union_sql = " UNION ALL ".join(view_parts)

                outer_cols = ", ".join([f'sub."{c}"' for c in all_data_cols])
                geom_col_name = next((m['geom_col_name'] for m in table_metas if m['geom_col_name']), None)
                geom_outer = f', sub."{geom_col_name}"' if geom_col_name else ''

                create_view_sql = (
                    f"CREATE VIEW {TARGET_SCHEMA}.{specific_view_name} AS "
                    f"SELECT "
                    f"  reg.view_seq AS seq, "
                    f"  sub.manage_id, sub.project_name, sub.source_gpkg, "
                    f"  sub.source_table, sub.qfield_type, "
                    f"  {outer_cols}, "                                 # 일반 데이터 컬럼
                    f"  sub.added_at"                                   # ✅ geometry 앞 등록시간
                    f"  {geom_outer} "                                  # ✅ geometry 맨 마지막
                    f"FROM ({union_sql}) sub "
                    f"JOIN {TARGET_SCHEMA}.qfield_total_seq_registry reg "
                    f"  ON reg.source_table = sub.source_table "
                    f" AND reg.origin_seq = sub.origin_seq"
                )

                try:
                    cur.execute(f"DROP VIEW IF EXISTS {TARGET_SCHEMA}.{specific_view_name} CASCADE")
                    cur.execute(create_view_sql)
                    print(f"      ✅ 뷰 생성 완료: {TARGET_SCHEMA}.{specific_view_name}")
                except Exception as view_err:
                    print(f"      ❌ 뷰 생성 실패: {specific_view_name} → {view_err}")

    except Exception as e:
        print(f"      ⚠️ 뷰 갱신 오류: {e}")
    finally:
        try:
            if conn:
                conn.close()
        except Exception:
            pass

def update_total_view():
    """
    disaster.qfield_info 테이블을 동적으로 읽어 통합 뷰를 생성합니다.
    하드코딩 없이 타입별 컬럼 목록을 자동으로 파악하여 UNION ALL 구성합니다.
    """
    print(f"    📊 [통합 뷰 생성 시작] qfield.v_total_qfield_data")

    def col_or_null(actual_col, alias, existing_cols):
        """실제 컬럼이 뷰에 존재하면 참조, 없으면 NULL로 대체"""
        if actual_col and actual_col in existing_cols:
            return f'"v"."{actual_col}" AS "{alias}"'
        return f'NULL AS "{alias}"'

    def parse_column_list(raw_list):
        """PostgreSQL 배열 형식 또는 문자열을 파이썬 리스트로 파싱"""
        if isinstance(raw_list, list):
            return raw_list
        if isinstance(raw_list, str):
            cleaned = raw_list.strip()
            if cleaned.startswith('{') and cleaned.endswith('}'):
                inner = cleaned[1:-1]
                return [c.strip().strip('"') for c in inner.split(',') if c.strip()]
            return [c.strip() for c in cleaned.split(',') if c.strip()]
        return []

    conn = None
    try:
        conn = get_pg_conn()
        conn.autocommit = True
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)

        # ================================
        # 1. disaster.qfield_info에서 타입별 컬럼 목록 로드
        # ================================
        cur.execute(f"""
            SELECT qfield_type, column_list
            FROM {QFIELD_INFO_SCHEMA}.{QFIELD_INFO_TABLE}
            ORDER BY id
        """)
        qfield_info_rows = cur.fetchall()

        if not qfield_info_rows:
            print(f"    ⚠️ [통합 뷰 스킵] qfield_info 데이터 없음")
            return

        # ================================
        # 2. 타입별 역할명(접두사 제거) 분류
        # ================================
        all_role_names = {}
        type_col_map = {}

        for row in qfield_info_rows:
            q_type = row['qfield_type']
            col_list = parse_column_list(row['column_list'])
            prefix = f"{q_type}_"
            role_map = {}

            for col in col_list:
                role = col[len(prefix):] if col.lower().startswith(prefix) else col
                role_map[role] = col
                all_role_names[role] = True

            # record_txt: STT 결과 컬럼 (qfield_info에 없지만 뷰에 존재)
            if 'record' in role_map:
                role_map['record_txt'] = f"{q_type}_record_txt"

            type_col_map[q_type] = role_map
            print(f"    📋 [{q_type}] 역할 매핑: {role_map}")

        all_role_names['record_txt'] = True

        # 컬럼 출력 순서 고정
        ordered_roles = [
            'facilities_name',
            'height', 'length', 'breadth', 'diameter',
            'photo_1', 'photo_2', 'photo_3', 'photo_4', 'photo_5',
            'record', 'record_txt',
            'd_date',
        ]
        # 위 목록에 없는 나머지 역할명 뒤에 추가 (예: snow의 slope 등)
        for role in all_role_names:
            if role not in ordered_roles:
                ordered_roles.append(role)

        print(f"    📋 [최종 역할 순서] {ordered_roles}")

        # ================================
        # 3. 타입별 뷰 확인 후 UNION ALL 파트 생성
        # ================================
        union_parts = []
        included_types = []

        for row in qfield_info_rows:
            q_type = row['qfield_type']
            view_name = f"{q_type}_v_qfield_data"

            cur.execute("""
                SELECT EXISTS (
                    SELECT 1 FROM information_schema.views
                    WHERE table_schema = %s AND table_name = %s
                )
            """, (TARGET_SCHEMA, view_name))

            if not cur.fetchone()[0]:
                print(f"    ⏭️ [스킵] {view_name} 뷰 없음 (아직 데이터 미수집)")
                continue

            cur.execute("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
            """, (TARGET_SCHEMA, view_name))
            existing_cols = set(r['column_name'] for r in cur.fetchall())

            role_map = type_col_map.get(q_type, {})

            role_selects = []
            for role in ordered_roles:
                actual_col = role_map.get(role)
                role_selects.append(col_or_null(actual_col, role, existing_cols))

            role_select_sql = ",\n    ".join(role_selects)

            geom_select = (
                'v."geometry"'
                if 'geometry' in existing_cols
                else 'NULL::geometry AS "geometry"'
            )

            part = f"""-- {q_type}
SELECT
    (v.qfield_type || '_' || CAST(v.seq AS VARCHAR)) AS total_seq,
    v.seq                                             AS original_seq,
    v.manage_id, v.project_name, v.source_gpkg, v.source_table, v.qfield_type,
    {col_or_null('platform_type', 'platform_type', existing_cols)},
    {role_select_sql},
    {col_or_null('use_yn', 'use_yn', existing_cols)},
    m.owner,
    {col_or_null('added_at', 'added_at', existing_cols)},
    {geom_select}
FROM {TARGET_SCHEMA}.{view_name} v
LEFT JOIN {TARGET_SCHEMA}.qfield_data_manage m
       ON m.id = v.manage_id
      AND m.gpkg_name = v.source_gpkg"""

            union_parts.append(part)
            included_types.append(q_type)
            print(f"    ✅ [파트 추가] {view_name}")

        if not union_parts:
            print(f"    ⚠️ [통합 뷰 스킵] 유효한 타입별 뷰 없음")
            return

        # ================================
        # 4. CREATE OR REPLACE VIEW 실행
        # ================================
        total_view_sql = (
            f"CREATE OR REPLACE VIEW {TARGET_SCHEMA}.v_total_qfield_data AS\n"
            + "\nUNION ALL\n".join(union_parts)
        )

        cur.execute(total_view_sql)

        types_str = ', '.join(included_types)
        print(f"    ✅ [통합 뷰 생성 완료] {TARGET_SCHEMA}.v_total_qfield_data "
              f"({len(union_parts)}개 타입: {types_str})")

    except Exception as e:
        print(f"    ❌ [통합 뷰 생성 실패] {e}")
        import traceback
        traceback.print_exc()
    finally:
        if conn:
            conn.close()

def sync_single_project(project_data):
    """
    하나의 프로젝트에 대해 전체 동기화 프로세스를 수행합니다.
    1. 212 DB 권한 강제 주입 (다운로드 권한 확보).
    2. 로컬의 이전 파일들 삭제 (중복 충돌 방지).
    3. SDK를 이용한 최신 프로젝트 파일 벌크 다운로드.
    4. 분석 로직(GPKG 분석 및 적재) 호출.
    5. 매칭 데이터가 전혀 없는 프로젝트는 공간 절약을 위해 파일 삭제.
    """
    global client
    p_id, p_name, p_owner = project_data['id'], project_data['name'], project_data['owner']
    project_path = os.path.join(BASE_OUTPUT_DIR, p_id)

    # 1. 212 DB 직접 접근을 통한 admin 권한 활성화
    grant_admin_permission_via_db(p_id)
    time.sleep(1)

    # 2. 로컬 디렉토리 완전 초기화
    if os.path.exists(project_path):
        try: shutil.rmtree(project_path)
        except: pass
    os.makedirs(project_path, exist_ok=True)

    # 3. QFieldCloud 서버로부터 데이터 다운로드
    try:
        print(f"    🚀 [다운로드 시도] {p_name}")
        if not client: client = login_client()

        client.download_project(
            project_id=p_id,
            local_dir=project_path,
            filter_glob="*",
            show_progress=False,
            force_download=True
        )
        print(f"    ✅ [다운로드 완료] {p_name}")

        # 4. 분석 및 적재 시작
        matched = process_gpkg_to_db(p_id, project_path, p_name, p_owner)

        # 5. 불필요한 파일 정리
        if not matched:
            print(f"    🗑️ [파일 삭제] 매칭 레이어 없음")
            try: shutil.rmtree(project_path)
            except: pass

    except Exception as e:
        # 인증 오류(401) 발생 시 로그인을 재시도하도록 클라이언트 초기화
        if "401" in str(e) or "Unauthorized" in str(e):
            client = login_client()
        print(f"    ⚠️ {p_name} 처리 실패: {e}")


def _latest_finished_job(cur, project_id, job_type, project_match_sql):
    cur.execute(f"""
        SELECT id, finished_at
        FROM public.core_job
        WHERE {project_match_sql}
          AND type = %s
          AND status = 'finished'
        ORDER BY finished_at DESC
        LIMIT 1
    """, (project_id, job_type))
    return cur.fetchone()


def _build_project_sync_token(cur, project_id, job_match_sql, project_match_sql):
    """
    앱 delta와 QGIS 파일 업로드를 모두 변경으로 인식합니다.
    QGIS에서 객체를 추가해 올리면 delta_apply가 아니라
    process_projectfile / data_last_updated_at만 갱신됩니다.
    """
    delta_row = _latest_finished_job(cur, project_id, 'delta_apply', job_match_sql)
    file_row = _latest_finished_job(cur, project_id, 'process_projectfile', job_match_sql)

    cur.execute(f"""
        SELECT id, data_last_updated_at
        FROM public.core_project
        WHERE {project_match_sql}
    """, (project_id,))
    proj_row = cur.fetchone()
    if not proj_row:
        return "PROJECT_NOT_FOUND"

    parts = []
    if delta_row and delta_row['finished_at']:
        parts.append(f"delta_{str(delta_row['id'])}_{str(delta_row['finished_at'])}")
    if file_row and file_row['finished_at']:
        parts.append(f"file_{str(file_row['id'])}_{str(file_row['finished_at'])}")
    if proj_row['data_last_updated_at']:
        parts.append(f"upd_{str(proj_row['data_last_updated_at'])}")
    if not parts:
        return "NO_JOB"
    return "|".join(parts)


def get_latest_job_id(project_id):
    """
    212 DB에서 앱 동기화(delta_apply)와 QGIS 파일 업로드를 함께 조회합니다.
    """
    conn = None
    try:
        conn = get_qfc_db_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
        return _build_project_sync_token(cur, project_id, "project_id = %s::uuid", "id = %s::uuid")
    except Exception as e:
        err = str(e)
        # uuid 캐스팅 오류 시 캐스팅 없이 재시도
        if "invalid input syntax" in err or "uuid" in err:
            try:
                conn2 = get_qfc_db_conn()
                cur2 = conn2.cursor(cursor_factory=psycopg2.extras.DictCursor)
                token = _build_project_sync_token(cur2, project_id, "project_id::text = %s", "id::text = %s")
                conn2.close()
                return token
            except:
                pass
        print(f"    ⚠️ [Job DB 조회 오류] {project_id}: {e}")
        return "JOB_CHECK_ERROR"
    finally:
        if conn:
            conn.close()


def project_has_running_file_process(project_id):
    """QGIS 업로드 직후 process_projectfile이 끝나기 전에는 동기화를 미룹니다."""
    conn = None
    try:
        conn = get_qfc_db_conn()
        cur = conn.cursor()
        cur.execute("""
            SELECT 1
            FROM public.core_job
            WHERE project_id = %s::uuid
              AND type = 'process_projectfile'
              AND status IN ('pending', 'queued', 'started')
            LIMIT 1
        """, (project_id,))
        return cur.fetchone() is not None
    except Exception as e:
        print(f"    ⚠️ [파일 처리 상태 조회 오류] {project_id}: {e}")
        return False
    finally:
        if conn:
            conn.close()


def get_all_projects_from_db():
    """
    운영 중인 전체 프로젝트 목록을 212 DB에서 실시간으로 조회합니다.
    API 대신 DB를 직접 조회함으로써 서버 부하를 줄이고 유저 이름 등을 조인하여 가져옵니다.
    """
    projects = []
    conn = None
    try:
        conn = get_qfc_db_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
        query = "SELECT p.id, p.name, u.username as owner_name FROM public.core_project p JOIN public.core_user u ON p.owner_id = u.id"
        cur.execute(query)
        for r in cur.fetchall():
            projects.append({'id': str(r['id']), 'name': r['name'], 'owner': r['owner_name']})
    except Exception as e:
        print(f"⚠️ 운영 DB 조회 에러: {e}")
    finally:
        if conn: conn.close()
    return projects

def cleanup_deleted_projects(current_project_ids):
    """
    QFieldCloud에서 삭제된 프로젝트(유령 데이터)를 DB에서 정리한다.
    - use_yn = 'y' 인 활성 프로젝트만 체크 (이미 'n' 처리된 건 반복 감지 방지)
    - 물리 테이블 use_yn = 'n' 소프트 삭제
    - qfield_data_manage use_yn = 'n' 업데이트
    - VIEW 재생성
    """
    if not current_project_ids:
        return

    conn = None
    ghost_found = False

    try:
        conn = get_pg_conn()
        conn.autocommit = True
        cur = conn.cursor()

        id_params_str = str(tuple(current_project_ids)) if len(current_project_ids) > 1 else f"('{current_project_ids[0]}')"

        # ✅ use_yn = 'y' 인 활성 프로젝트 중에서만 삭제된 것을 감지
        cur.execute(f"""
            SELECT table_name, id, name 
            FROM {TARGET_SCHEMA}.qfield_data_manage
            WHERE id NOT IN {id_params_str}
              AND use_yn = 'y'
        """)
        ghost_list = cur.fetchall()

        if ghost_list:
            print(f"[{datetime.now()}] 🧹 삭제된 프로젝트 감지: {len(ghost_list)}개")

            for table_name, pid, pname in ghost_list:
                try:
                    # 물리 테이블 소프트 삭제
                    cur.execute(
                        f'UPDATE {TARGET_SCHEMA}."{table_name}" SET use_yn = %s',
                        ('n',)
                    )
                    # ✅ qfield_data_manage도 use_yn = 'n' 으로 업데이트 (반복 감지 방지 핵심)
                    cur.execute(
                        f"UPDATE {TARGET_SCHEMA}.qfield_data_manage SET use_yn = 'n' WHERE id = %s",
                        (pid,)
                    )
                    print(f"    🗑️ 소프트 삭제 완료 (use_yn=n): {pname} ({pid})")
                    ghost_found = True

                except Exception as e:
                    print(f"    ⚠️ 삭제 처리 실패: {table_name} → {e}")

    except Exception as e:
        print(f"⚠️ 유령 정리 오류: {e}")

    finally:
        if conn:
            conn.close()

    if ghost_found:
        update_unified_view()

def _parse_timestamp(val):
    """
    d_date 컬럼 값을 datetime으로 변환합니다.
    - 이미 datetime이면 그대로 반환
    - 문자열이면 여러 포맷을 순차 시도
    - 파싱 불가 또는 None이면 None 반환
    """
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass

    if isinstance(val, datetime):
        return val

    if isinstance(val, str):
        val = val.strip()
        if not val:
            return None
        # 현장 데이터에서 자주 쓰이는 포맷 순서대로 시도
        formats = [
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%dT%H:%M:%S.%f",
            "%Y-%m-%d",
            "%Y/%m/%d %H:%M:%S",
            "%Y/%m/%d",
            "%d/%m/%Y %H:%M:%S",
            "%d/%m/%Y",
            "%Y%m%d%H%M%S",
            "%Y%m%d",
        ]
        for fmt in formats:
            try:
                return datetime.strptime(val, fmt)
            except ValueError:
                continue
        print(f"        ⚠️ [d_date 파싱 실패] 지원하지 않는 형식: '{val}'")
        return None

    return None


def get_project_manage_rows(project_id):
    conn = None
    try:
        conn = get_pg_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
        cur.execute(f"""
            SELECT id, name, gpkg_name, table_name, owner, qfield_type, layer_name
            FROM {TARGET_SCHEMA}.qfield_data_manage
            WHERE id = %s AND use_yn = 'y'
        """, (project_id,))
        return [dict(r) for r in cur.fetchall()]
    except Exception as e:
        print(f"    ⚠️ [관리 테이블 조회 실패] {project_id}: {e}")
        return []
    finally:
        if conn:
            conn.close()


def _table_columns(cur, table_name):
    cur.execute("""
        SELECT column_name, udt_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
    """, (TARGET_SCHEMA, table_name))
    return cur.fetchall()


def project_has_pending_web_changes(project_id):
    """마지막 앱 동기화 스냅샷과 현재 DB 값이 다른 행이 있으면 웹 수정으로 봅니다."""
    rows = get_project_manage_rows(project_id)
    if not rows:
        return False

    conn = None
    try:
        conn = get_pg_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
        for manage in rows:
            table_name = manage['table_name']
            cols = _table_columns(cur, table_name)
            if not cols:
                continue
            col_names = [c['column_name'] for c in cols]
            if 'sync_snapshot' not in col_names or 'fid' not in col_names:
                continue
            geom_col = next((c['column_name'] for c in cols if c['udt_name'] == 'geometry'), None)
            survey_cols = [
                c for c in col_names
                if c not in SYNC_META_COLS and c != geom_col and not c.endswith('_txt')
            ]
            cur.execute(f'SELECT * FROM {TARGET_SCHEMA}."{table_name}" WHERE use_yn = \'y\' AND fid IS NOT NULL')
            for db_row in cur.fetchall():
                stored = db_row.get('sync_snapshot')
                if not stored:
                    continue
                if isinstance(stored, str):
                    stored = json.loads(stored)
                current = _row_snapshot(dict(db_row), survey_cols, geom_col)
                if not _snapshot_equals(current, stored):
                    return True
        return False
    except Exception as e:
        print(f"    ⚠️ [웹 변경 감지 실패] {project_id}: {e}")
        return False
    finally:
        if conn:
            conn.close()


def load_qgis_layer_index(project_path):
    """QGIS 프로젝트에서 레이어 ID와 CRS를 읽습니다."""
    qgs_path = None
    for name in os.listdir(project_path):
        if name.lower().endswith('.qgs'):
            qgs_path = os.path.join(project_path, name)
            break
    if not qgs_path:
        return {}, 'EPSG:5181'

    tree = ET.parse(qgs_path)
    root = tree.getroot()
    crs = 'EPSG:5181'
    authid = root.find('./projectCrs/spatialrefsys/authid')
    if authid is not None and authid.text:
        crs = authid.text.strip()

    layer_index = {}
    for layer in root.findall('./layer-tree-group/layer-tree-layer'):
        layer_id = layer.get('id')
        layer_name = layer.get('name')
        source = layer.get('source') or ''
        gpkg_name = None
        source_layer = layer_name
        if '.gpkg' in source.lower():
            gpkg_part = source.split('|')[0]
            gpkg_name = os.path.splitext(os.path.basename(gpkg_part))[0]
            if 'layername=' in source:
                source_layer = source.split('layername=')[-1]
        if layer_id:
            layer_index[source_layer] = {
                'layer_id': layer_id,
                'layer_name': layer_name or source_layer,
                'gpkg_name': gpkg_name,
                'crs': crs
            }
            if gpkg_name:
                layer_index[gpkg_name] = layer_index[source_layer]
    return layer_index, crs


def _attr_for_delta(val):
    if val is None:
        return None
    try:
        if pd.isna(val):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(val, datetime):
        if val.hour == 0 and val.minute == 0 and val.second == 0:
            return val.strftime('%Y-%m-%d')
        return val.strftime('%Y-%m-%d %H:%M:%S')
    return val


def _geom_to_layer_wkt(geom, layer_crs):
    geom = _geom_to_wkb(geom)
    if geom is None:
        return None
    transformer = Transformer.from_crs(3857, layer_crs, always_xy=True)
    projected = shapely_transform(transformer.transform, geom)
    return projected.wkt


def download_project_files(project_id, project_path):
    global client
    if os.path.exists(project_path):
        try:
            shutil.rmtree(project_path)
        except Exception:
            pass
    os.makedirs(project_path, exist_ok=True)
    if not client:
        client = login_client()
    client.download_project(
        project_id=project_id,
        local_dir=project_path,
        filter_glob="*",
        show_progress=False,
        force_download=True
    )


def wait_for_delta_apply(project_id, previous_job_id, timeout=90):
    deadline = time.time() + timeout
    while time.time() < deadline:
        current_job_id = get_latest_job_id(project_id)
        if current_job_id not in (previous_job_id, "JOB_CHECK_ERROR", "NO_JOB", "PROJECT_NOT_FOUND"):
            return True
        conn = None
        try:
            conn = get_qfc_db_conn()
            cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)
            cur.execute("""
                SELECT status
                FROM public.core_job
                WHERE project_id = %s::uuid
                  AND type = 'delta_apply'
                ORDER BY created_at DESC
                LIMIT 1
            """, (project_id,))
            row = cur.fetchone()
            if row and row['status'] in ('failed', 'error'):
                print(f"    ❌ [delta_apply 실패] {project_id} status={row['status']}")
                return False
        except Exception as e:
            print(f"    ⚠️ [delta_apply 대기 오류] {e}")
        finally:
            if conn:
                conn.close()
        time.sleep(2)
    print(f"    ⚠️ [delta_apply 대기 시간 초과] {project_id}")
    return False


def push_web_changes_to_qfield(project_data):
    """
    웹에서 수정한 기존 행만 QFieldCloud patch delta로 올립니다.
    웹의 신규 등록/삭제는 대상에서 제외합니다.
    """
    global client
    project_id = project_data['id']
    project_path = os.path.join(BASE_OUTPUT_DIR, project_id)
    manage_rows = get_project_manage_rows(project_id)
    if not manage_rows:
        return False

    try:
        print(f"    ⬆️ [웹→앱 반영 준비] {project_data['name']}")
        download_project_files(project_id, project_path)
    except Exception as e:
        if "401" in str(e) or "Unauthorized" in str(e):
            client = login_client()
        print(f"    ⚠️ 웹 변경 반영용 다운로드 실패: {e}")
        return False

    layer_index, default_crs = load_qgis_layer_index(project_path)
    deltas = []

    conn = None
    try:
        conn = get_pg_conn()
        cur = conn.cursor(cursor_factory=psycopg2.extras.DictCursor)

        for manage in manage_rows:
            table_name = manage['table_name']
            gpkg_name = manage['gpkg_name']
            layer_name = manage.get('layer_name') or gpkg_name
            layer_meta = layer_index.get(layer_name) or layer_index.get(gpkg_name)
            if not layer_meta:
                print(f"        ⏭️ [스킵] 레이어 ID 없음: {gpkg_name}")
                continue

            gpkg_path = os.path.join(project_path, f"{gpkg_name}.gpkg")
            if not os.path.exists(gpkg_path):
                print(f"        ⏭️ [스킵] GPKG 없음: {gpkg_name}")
                continue

            gdf = gpd.read_file(gpkg_path, layer=layer_name, fid_as_index=True).reset_index()
            app_by_fid = {}
            geom_col = gdf.geometry.name if isinstance(gdf, gpd.GeoDataFrame) else None
            for rec in gdf.itertuples(index=False):
                row_dict = rec._asdict()
                if row_dict.get('fid') is None:
                    continue
                app_by_fid[int(row_dict['fid'])] = row_dict

            cols = _table_columns(cur, table_name)
            col_names = [c['column_name'] for c in cols]
            db_geom_col = next((c['column_name'] for c in cols if c['udt_name'] == 'geometry'), None)
            survey_cols = [
                c for c in col_names
                if c not in SYNC_META_COLS and c != db_geom_col and not c.endswith('_txt')
            ]

            cur.execute(
                f'SELECT * FROM {TARGET_SCHEMA}."{table_name}" WHERE use_yn = \'y\' AND fid IS NOT NULL'
            )
            for db_row in cur.fetchall():
                stored = db_row.get('sync_snapshot')
                if not stored:
                    continue
                if isinstance(stored, str):
                    stored = json.loads(stored)
                current = _row_snapshot(dict(db_row), survey_cols, db_geom_col)
                if _snapshot_equals(current, stored):
                    continue

                fid = int(db_row['fid'])
                app_row = app_by_fid.get(fid)
                if not app_row:
                    print(f"        ⏭️ [스킵] 앱에 없는 fid={fid} (웹 신규/삭제는 반영하지 않음)")
                    continue

                new_attrs = {}
                old_attrs = {}
                for col in survey_cols:
                    db_val = _normalize_compare_value(db_row.get(col))
                    app_val = _normalize_compare_value(app_row.get(col))
                    if db_val != app_val:
                        new_attrs[col] = _attr_for_delta(db_row.get(col))
                        old_attrs[col] = _attr_for_delta(app_row.get(col))

                new_geom = None
                old_geom = None
                if db_geom_col and geom_col:
                    db_sig = _geom_signature(db_row.get(db_geom_col))
                    app_geom_3857 = None
                    app_geom = app_row.get(geom_col)
                    if app_geom is not None:
                        app_gdf = gpd.GeoSeries([app_geom], crs=gdf.crs or layer_meta['crs']).to_crs(epsg=3857)
                        app_geom_3857 = app_gdf.iloc[0]
                    app_sig = _geom_signature(app_geom_3857)
                    if db_sig != app_sig:
                        new_geom = _geom_to_layer_wkt(db_row.get(db_geom_col), layer_meta['crs'] or default_crs)
                        old_geom = app_geom.wkt if app_geom is not None else None

                if not new_attrs and new_geom is None:
                    _refresh_sync_snapshot(cur, TARGET_SCHEMA, table_name, db_row['seq'], current, fid)
                    continue

                delta = {
                    'uuid': str(uuid.uuid4()),
                    'clientId': WEB_SYNC_CLIENT_ID,
                    'localPk': str(fid),
                    'sourcePk': str(fid),
                    'localLayerId': layer_meta['layer_id'],
                    'sourceLayerId': layer_meta['layer_id'],
                    'localLayerName': layer_meta['layer_name'],
                    'localLayerCrs': layer_meta['crs'] or default_crs,
                    'method': 'patch',
                    'old': {'attributes': old_attrs},
                    'new': {'attributes': new_attrs}
                }
                if old_geom is not None:
                    delta['old']['geometry'] = old_geom
                if new_geom is not None:
                    delta['new']['geometry'] = new_geom
                deltas.append(delta)
        conn.commit()
    except Exception as e:
        if conn:
            conn.rollback()
        print(f"    ❌ [웹 변경 delta 생성 실패] {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        if conn:
            conn.close()

    if not deltas:
        print(f"    ⏭️ [웹→앱] 올릴 수정 없음: {project_data['name']}")
        return False

    payload = {
        'deltas': deltas,
        'files': [],
        'id': str(uuid.uuid4()),
        'project': project_id,
        'version': '1.0'
    }
    tmp_path = None
    previous_job_id = get_latest_job_id(project_id)
    try:
        if not client:
            client = login_client()
        with tempfile.NamedTemporaryFile('w', suffix='.json', delete=False, encoding='utf-8') as tmp:
            json.dump(payload, tmp, ensure_ascii=False)
            tmp_path = tmp.name
        print(f"    ⬆️ [웹→앱 delta 전송] {project_data['name']} ({len(deltas)}건)")
        client.push_delta(project_id=project_id, delta_filename=tmp_path)
        applied = wait_for_delta_apply(project_id, previous_job_id)
        if not applied:
            return False
        print(f"    ✅ [웹→앱 반영 완료] {project_data['name']}")
        return True
    except Exception as e:
        if "401" in str(e) or "Unauthorized" in str(e):
            client = login_client()
        print(f"    ❌ [웹→앱 delta 전송 실패] {e}")
        return False
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass


# ========== 메인 실행 루프 (Infinite Loop) ==========
# 30초 간격으로 무한 반복하며 QFieldCloud의 모든 프로젝트를 감시합니다.
last_jobs_cache = {}
print(f"[{datetime.now()}] 🚀 실시간 동기화 엔진 가동 중...")

while True:
    try:
        current_projects = get_all_projects_from_db()
        current_project_ids = [p['id'] for p in current_projects]
        cleanup_deleted_projects(current_project_ids)

        cycle_updated = False  # ✅ 추가 1: 사이클 변경 여부 초기화

        for p in current_projects:
            p_id = p['id']

            current_job_id = get_latest_job_id(p_id)

            if current_job_id == "PROJECT_NOT_FOUND":
                print(f"    ⚠️ [스킵] {p['name']} - DB에 없는 프로젝트")
                continue

            if current_job_id == "JOB_CHECK_ERROR":
                continue

            if project_has_running_file_process(p_id):
                continue

            needs_sync = (
                p_id not in last_jobs_cache
                or current_job_id != last_jobs_cache[p_id]
            )
            needs_web_push = project_has_pending_web_changes(p_id)

            if needs_web_push:
                print(f"[{datetime.now()}] 📝 웹 수정 감지: {p['name']} (소유자: {p['owner']})")
                pushed = push_web_changes_to_qfield(p)
                if pushed:
                    needs_sync = True
                    current_job_id = get_latest_job_id(p_id)

            if needs_sync:
                print(f"[{datetime.now()}] 🔄 변경 감지: {p['name']} (소유자: {p['owner']})")
                sync_single_project(p)
                last_jobs_cache[p_id] = current_job_id
                cycle_updated = True  # ✅ 추가 2: 변경 발생 표시

        # ✅ 추가 3: 전체 프로젝트 순회 완료 후 통합 뷰 갱신
        if cycle_updated:
            update_total_view()

    except Exception as e:
        print(f"⚠️ 루프 에러: {e}")
        time.sleep(5)
        client = login_client()

    print(f"[{datetime.now()}] 💤 대기중... ({CHECK_INTERVAL}초)")
    time.sleep(CHECK_INTERVAL)
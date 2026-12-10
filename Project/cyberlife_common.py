# -*- coding: utf-8 -*-
"""
cyberlife_common.py  -  shared foundation for every CyberLife notebook.

Every notebook starts with:

    from cyberlife_common import *
    ctx = connect(spark=True, sql=False)        # validates config, proves connectivity (read + WRITE), starts Spark

All configuration comes from environment variables (or a .env file next to the notebooks), so every notebook runs the
same way against the same lake. See .env.example for the full list.
"""
import os, sys, re, io, json, time, uuid, struct, hashlib, importlib, datetime as dt
from contextlib import contextmanager
from functools import reduce
import pandas as pd

__all__ = ["os", "sys", "re", "io", "json", "time", "uuid", "hashlib", "dt", "reduce", "pd", "log", "fail", "require", "step",
           "P", "show", "PipelineError", "connect", "Ctx", "ZONES", "MODEL", "ENTITIES", "load_dotenv", "write_zone", "read_zone",
           "write_json", "read_json", "latest_json", "zone_root", "SqlClient", "CFG", "mermaid_erd", "rm_zone", "zone_exists", "PARQUET_TARGET_MB", "PoolManager",
           "SOURCE", "SOURCE_ENTITIES", "SOURCE_OF", "MAINLAND", "PREFIX_CATEGORY", "DOMAINS", "open_lakes", "read_raw", "latest_ingest", "sp_iso_date", "sp_strip", "RUN_ID"]

try:
    display
except NameError:
    from IPython.display import display

RUN_ID = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
_T0 = time.perf_counter()

# ======================================================================================================================
# logging / fail-fast primitives
# ======================================================================================================================
class PipelineError(RuntimeError):
    """Every deliberate stop. A notebook never continues past one."""

def log(msg, level="INFO"):
    if level == "DEBUG" and os.environ.get("CYBERLIFE_VERBOSE", "1") != "1":
        return
    print(f"[{dt.datetime.now().strftime('%H:%M:%S')}] [{level:<5}] {msg}", flush=True)

def fail(msg):
    log(msg, "FATAL")
    raise PipelineError(msg)

def require(cond, msg):
    if not cond:
        fail(msg)

@contextmanager
def step(name):
    t = time.perf_counter()
    log(f">> {name}")
    try:
        yield
    except Exception as e:
        log(f"XX {name} FAILED after {time.perf_counter() - t:.1f}s -> {type(e).__name__}: {str(e)[:300]}", "FATAL")
        raise
    else:
        log(f"OK {name} ({time.perf_counter() - t:.1f}s)")

def P(*parts):
    return "/".join(str(p).strip("/") for p in parts if str(p).strip("/"))

def show(obj):
    display(obj)

# ======================================================================================================================
# configuration: environment variables / .env
# ======================================================================================================================
def load_dotenv(path=None):
    """Load KEY=VALUE lines from .env (never overrides variables that are already set). Returns the file used or None."""
    candidates = [path] if path else [os.environ.get("CYBERLIFE_DOTENV"), ".env", "../.env"]
    for p in [c for c in candidates if c]:
        if os.path.isfile(p):
            for line in open(p, encoding="utf-8"):
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                v = v.strip()
                if v[:1] in ("'", '"'):                       # quoted value: take what is inside the quotes
                    end = v.find(v[0], 1)
                    v = v[1:end] if end > 0 else v[1:]
                else:                                          # unquoted: drop an inline "  # comment"
                    v = re.split(r"\s+#", v, maxsplit=1)[0].strip()
                os.environ.setdefault(k.strip(), v)
            return os.path.abspath(p)
    return None

def _ph(v):
    return v is None or (isinstance(v, str) and (v.strip() == "" or (v.strip().startswith("<") and v.strip().endswith(">"))))

class _Cfg:
    """Read-only view of the environment. Same variable names in every notebook."""
    def __init__(self):
        e = os.environ.get
        self.env = e("CYBERLIFE_ENV", "auto")                        # auto | synapse | local | other
        self.storage_mode = e("CYBERLIFE_STORAGE_MODE", "adls")      # adls | localfs
        self.local_base = e("CYBERLIFE_LOCAL_FS_BASE", "./lake_local")
        self.account = e("AZURE_STORAGE_ACCOUNT")
        self.container = e("AZURE_CONTAINER")                        # holds landing/ (and, by default, every other zone)
        self.raw_container = e("AZURE_RAW_CONTAINER") or self.container
        self.auth_mode = e("AZURE_AUTH_MODE", "account_key")         # synapse | account_key | sas | service_principal
        self.key, self.sas = e("AZURE_STORAGE_KEY"), e("AZURE_STORAGE_SAS")
        self.tenant, self.client_id, self.client_secret = e("AZURE_TENANT_ID"), e("AZURE_CLIENT_ID"), e("AZURE_CLIENT_SECRET")
        self.roots = {z: e(f"CYBERLIFE_{z.upper()}_ROOT", z) for z in ZONES}
        # serverless SQL
        self.workspace, self.sql_server = e("SYNAPSE_WORKSPACE"), e("SYNAPSE_SQL_SERVER")
        self.sql_database = e("SYNAPSE_SQL_DATABASE", "cyberlife_explore")
        self.sql_backend = e("SYNAPSE_SQL_BACKEND", "pyodbc")        # pyodbc | jdbc
        self.sql_auth = e("SYNAPSE_SQL_AUTH", "aad_sp")              # sql_login | aad_sp | aad_default | aad_interactive | synapse_token
        self.sql_user, self.sql_password = e("SYNAPSE_SQL_USER"), e("SYNAPSE_SQL_PASSWORD")
        self.sql_storage_auth = e("SYNAPSE_STORAGE_AUTH", "passthrough")   # passthrough | managed_identity | sas
        self.sql_odbc_version = e("SYNAPSE_ODBC_VERSION", "18")
        self.sql_create_database = e("SYNAPSE_CREATE_DATABASE", "1") == "1"
        # dedicated SQL pool (the warehouse)
        self.pool = e("SYNAPSE_DEDICATED_POOL")                      # e.g. sqlpool_cyberlife (this is also the database name)
        self.dw_server = e("SYNAPSE_DW_SERVER") or (f"{self.workspace}.sql.azuresynapse.net" if self.workspace else None)
        self.resource_group, self.subscription = e("AZURE_RESOURCE_GROUP"), e("AZURE_SUBSCRIPTION_ID")
        self.pool_auto_resume = e("SYNAPSE_POOL_AUTO_RESUME", "1") == "1"
        self.pool_auto_pause = e("SYNAPSE_POOL_AUTO_PAUSE", "1") == "1"
        self.dw_load_auth = e("SYNAPSE_DW_LOAD_AUTH", "auto")        # auto | storage_key | sas | managed_identity | passthrough
        # spark
        self.spark_master = e("SPARK_MASTER", "local[*]")
        self.spark_memory = e("SPARK_DRIVER_MEMORY", "4g")
        self.hadoop_azure = e("HADOOP_AZURE_COORD")                  # None = auto-detect from pyspark
        self.mssql_jdbc = e("MSSQL_JDBC_COORD", "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11")
        # business
        self.as_of = e("CYBERLIFE_AS_OF_DATE")                       # YYYY-MM-DD; None = derived per notebook (see notebook 02)

ZONES = ["landing", "raw", "processed", "quarantine", "curated", "warehouse", "reports", "docs"]
CFG = None

# ======================================================================================================================
# data model: single source of truth used by notebooks 01-06  (grain, keys, partitioning)
# ======================================================================================================================
ENTITIES = ["customers", "products", "stores", "sales"]
MODEL = {
    "dim_date":     dict(kind="dimension", grain="one row per calendar day", sk="date_key", sk_type="int (yyyymmdd)", nk="full_date",
                         scd="static", partition_by=None, source=None),
    "dim_customer": dict(kind="dimension", grain="one row per customer", sk="customer_sk", sk_type="bigint", nk="customer_id",
                         scd="type 1 (type 2 columns reserved)", partition_by=None, source="processed/customers"),
    "dim_product":  dict(kind="dimension", grain="one row per product (SKU)", sk="product_sk", sk_type="bigint", nk="product_sku",
                         scd="type 1 (type 2 columns reserved)", partition_by=None, source="processed/products"),
    "dim_store":    dict(kind="dimension", grain="one row per store", sk="store_sk", sk_type="bigint", nk="store_id",
                         scd="type 1", partition_by=None, source="processed/stores"),
    "fact_sales":   dict(kind="fact", grain="one row per sales order line (source order_item_id); OrderID is a degenerate dimension",
                         sk="sales_sk", sk_type="bigint", nk="sales_key",
                         scd=None, partition_by=["order_year"], source="processed/sales"),
}

# ----------------------------------------------------------------------------------------------------------------------
# source contract: what the source system (source_system/, the mimicked ERP API) delivers into landing/.
# The source is operational (normalized) - NOT a star schema.  Landing and raw hold these files exactly as delivered.
#   landing/<entity>/<batch_id>/<file>      one folder per delivered batch
#   landing/_control/batch_<batch_id>.json  written LAST by the source: file list, row counts, sha256 (commit marker, no quality info)
#   raw/<entity>/<batch_id>/<file>          byte-identical copy made by notebook 00b (verified by sha256)
# ----------------------------------------------------------------------------------------------------------------------
SOURCE = {
    "customers":          dict(fmt="csv",  key="customer_id",   cols=["customer_id", "customer_code", "first_name", "last_name", "email", "phone", "birth_date", "customer_type", "created_date"]),
    "customer_addresses": dict(fmt="csv",  key="address_id",    cols=["address_id", "customer_id", "address_line1", "address_line2", "postal_code", "latitude", "longitude", "is_primary"]),
    "product_categories": dict(fmt="json", key="category_code", cols=["category_code", "category_name", "description"]),
    "products":           dict(fmt="json", key="product_id",    cols=["product_id", "sku", "product_name", "category_code", "description", "list_price", "launch_date", "is_active"]),
    "stores":             dict(fmt="xlsx", key="store_id",      cols=["store_id", "store_code", "store_name", "state_code", "latitude", "longitude", "store_type", "open_date"]),
    "orders":             dict(fmt="csv",  key="order_id",      cols=["order_id", "customer_id", "store_id", "order_date", "sales_channel", "payment_method", "currency", "ship_state"]),
    "order_items":        dict(fmt="csv",  key="order_item_id", cols=["order_item_id", "order_id", "line_number", "product_id", "quantity", "unit_price", "discount_pct", "line_total"]),
}
SOURCE_ENTITIES = list(SOURCE)
SOURCE_OF = {"customers": "customers", "products": "products", "stores": "stores", "sales": "order_items"}   # processed entity -> its driving source table
MAINLAND = ["AL","AZ","AR","CA","CO","CT","DE","FL","GA","ID","IL","IN","IA","KS","KY","LA","ME","MD","MA","MI","MN","MS","MO","MT","NE","NV","NH","NJ",
            "NM","NY","NC","ND","OH","OK","OR","PA","RI","SC","SD","TN","TX","UT","VT","VA","WA","WV","WI","WY"]
PREFIX_CATEGORY = {"AP": "Personal Assistant", "RK": "Law Enforcement & Military", "JS": "Industrial", "AX": "Domestic Maintenance",
                   "PR": "Caregiving", "WR": "Hospitality", "HM": "Agriculture"}
DOMAINS = {"customer_type": ["Residential", "Business"], "store_type": ["Retail", "Experience Center", "Business Sales"],
           "sales_channel": ["In-Store", "Online", "Business Contract"], "payment_method": ["Credit Card", "Financing", "Wire Transfer", "Debit Card"],
           "currency": ["USD"]}
PARQUET_TARGET_MB = (128, 512)   # target Parquet file size range; drives the partitioning choices above

def mermaid_erd():
    return """erDiagram
    dim_date     ||--o{ fact_sales : "order_date_key"
    dim_customer ||--o{ fact_sales : "customer_sk"
    dim_product  ||--o{ fact_sales : "product_sk"
    dim_store    ||--o{ fact_sales : "store_sk"
    fact_sales {
        bigint sales_sk PK
        bigint sales_key "source order_item_id"
        string order_id "degenerate dimension"
        int    order_line_number
        int    order_date_key FK
        bigint customer_sk FK
        bigint product_sk FK
        bigint store_sk FK
        int    quantity
        decimal unit_price
        decimal discount_pct
        decimal gross_amount
        decimal sales_amount
        string currency
        string sales_channel
        string payment_method
        string ship_state
        int    order_year "partition"
    }
    dim_date { int date_key PK }
    dim_customer { bigint customer_sk PK "customer_id = natural key" }
    dim_product { bigint product_sk PK "product_sku = natural key" }
    dim_store { bigint store_sk PK "store_id = natural key" }"""

# ======================================================================================================================
# storage abstraction (ADLS Gen2 SDK, or a local folder for dry runs)
# ======================================================================================================================
class LocalLake:
    kind = "localfs"
    def __init__(self, base, container):
        from pathlib import Path
        self.root = Path(base).resolve() / container
        self.container = container
    def describe(self):        return str(self.root)
    def _p(self, rel):         return self.root / rel
    def check(self):
        self.root.mkdir(parents=True, exist_ok=True)           # a dry-run lake is just a folder: create it on first use
        require(self.root.is_dir(), f"Local lake folder {self.root} is not usable (CYBERLIFE_LOCAL_FS_BASE/<container>).")
    def list_files(self, rel_dir):
        d = self._p(rel_dir)
        require(d.is_dir(), f"Directory not found: {self.describe()}/{rel_dir}")
        return sorted(({"name": p.name, "path": P(rel_dir, p.name), "size": p.stat().st_size} for p in d.iterdir() if p.is_file()), key=lambda x: x["name"])
    def try_list(self, rel):
        return self.list_files(rel) if self._p(rel).is_dir() else None
    def tree(self, rel):
        """Every file below rel (recursive); None if rel does not exist."""
        d = self._p(rel)
        if not d.is_dir(): return None
        return sorted(({"name": p.name, "path": P(rel, p.relative_to(d).as_posix()), "size": p.stat().st_size} for p in d.rglob("*") if p.is_file()), key=lambda x: x["path"])
    def read_bytes(self, rel): return self._p(rel).read_bytes()
    def exists(self, rel):     return self._p(rel).exists()
    def size(self, rel):       return self._p(rel).stat().st_size
    def write_bytes(self, rel, data, overwrite=False):
        p = self._p(rel); p.parent.mkdir(parents=True, exist_ok=True)
        require(overwrite or not p.exists(), f"Refusing to overwrite {rel}")
        p.write_bytes(data)
    def delete(self, rel):     self._p(rel).unlink()
    def spark_uri(self, rel=""): return self._p(rel).as_uri()


class AdlsLake:
    kind = "adls"
    def __init__(self, account, container, credential):
        from azure.storage.filedatalake import DataLakeServiceClient
        self.account, self.container = account, container
        self.service = DataLakeServiceClient(f"https://{account}.dfs.core.windows.net", credential=credential)
        self.fs = self.service.get_file_system_client(container)
    def describe(self):        return f"abfss://{self.container}@{self.account}.dfs.core.windows.net"
    def check(self):
        try:
            next(iter(self.fs.get_paths(max_results=1)), None)
        except Exception as e:
            fail(f"Cannot list container '{self.container}' in account '{self.account}': {type(e).__name__}: {str(e)[:400]}\n"
                 "  Check: account / container name, credential, role 'Storage Blob Data Contributor' (or SAS permissions), "
                 "storage firewall (your IP), and that hierarchical namespace is enabled.")
    def list_files(self, rel_dir):
        try:
            paths = list(self.fs.get_paths(path=rel_dir or None, recursive=False))
        except Exception as e:
            fail(f"Cannot list {self.describe()}/{rel_dir}: {type(e).__name__}: {str(e)[:300]}")
        return sorted(({"name": p.name.split("/")[-1], "path": p.name, "size": int(p.content_length or 0)} for p in paths if not p.is_directory),
                      key=lambda x: x["name"])
    def try_list(self, rel):
        try:
            return sorted(({"name": p.name.split("/")[-1], "path": p.name, "size": int(p.content_length or 0)}
                           for p in self.fs.get_paths(path=rel or None, recursive=False) if not p.is_directory), key=lambda x: x["name"])
        except Exception:
            return None
    def tree(self, rel):
        try:
            return sorted(({"name": p.name.split("/")[-1], "path": p.name, "size": int(p.content_length or 0)}
                           for p in self.fs.get_paths(path=rel or None, recursive=True) if not p.is_directory), key=lambda x: x["path"])
        except Exception:
            return None
    def read_bytes(self, rel): return self.fs.get_file_client(rel).download_file().readall()
    def exists(self, rel):     return self.fs.get_file_client(rel).exists()
    def size(self, rel):       return int(self.fs.get_file_client(rel).get_file_properties().size)
    def write_bytes(self, rel, data, overwrite=False):
        self.fs.get_file_client(rel).upload_data(data, overwrite=overwrite)
    def delete(self, rel):     self.fs.get_file_client(rel).delete_file()
    def spark_uri(self, rel=""):
        base = f"abfss://{self.container}@{self.account}.dfs.core.windows.net/"
        return (base + rel).rstrip("/") if rel else base


class _SynapseStorageCredential:
    def get_token(self, *scopes, **kwargs):
        from azure.core.credentials import AccessToken
        from notebookutils import mssparkutils
        return AccessToken(mssparkutils.credentials.getToken("Storage"), int(time.time()) + 1800)

def _storage_credential():
    c = CFG
    if c.auth_mode == "account_key":
        return c.key
    if c.auth_mode == "sas":
        from azure.core.credentials import AzureSasCredential
        return AzureSasCredential(c.sas.lstrip("?"))
    if c.auth_mode == "service_principal":
        from azure.identity import ClientSecretCredential
        return ClientSecretCredential(c.tenant, c.client_id, c.client_secret)
    return _SynapseStorageCredential()

# ======================================================================================================================
# validation (fail fast, all problems listed at once)
# ======================================================================================================================
def _detect_env():
    if CFG.env != "auto":
        return CFG.env
    try:
        import notebookutils            # noqa: F401
        return "synapse"
    except Exception:
        return "local"

def _validate(need_spark, need_sql, need_dw=False):
    c, problems = CFG, []
    def need(name, val, why):
        if _ph(val): problems.append(f"  - {name:<26} {why}")
    def one_of(name, val, allowed):
        if val not in allowed: problems.append(f"  - {name:<26} must be one of {sorted(allowed)}, got {val!r}")
    one_of("CYBERLIFE_ENV", c.env, {"auto", "synapse", "local", "other"})
    one_of("CYBERLIFE_STORAGE_MODE", c.storage_mode, {"adls", "localfs"})
    env = _detect_env()
    if c.storage_mode == "adls":
        one_of("AZURE_AUTH_MODE", c.auth_mode, {"synapse", "account_key", "sas", "service_principal"})
        need("AZURE_STORAGE_ACCOUNT", c.account, "storage account name")
        need("AZURE_CONTAINER", c.container, "container that holds landing/ and the lake zones")
        if c.auth_mode == "account_key": need("AZURE_STORAGE_KEY", c.key, "AZURE_AUTH_MODE=account_key")
        if c.auth_mode == "sas": need("AZURE_STORAGE_SAS", c.sas, "AZURE_AUTH_MODE=sas")
        if c.auth_mode == "service_principal":
            need("AZURE_TENANT_ID", c.tenant, "service principal"); need("AZURE_CLIENT_ID", c.client_id, "service principal")
            need("AZURE_CLIENT_SECRET", c.client_secret, "service principal")
        if c.auth_mode == "synapse" and env != "synapse":
            problems.append("  - AZURE_AUTH_MODE=synapse only works inside a Synapse notebook")
    if need_sql or need_dw:
        one_of("SYNAPSE_SQL_BACKEND", c.sql_backend, {"pyodbc", "jdbc"})
        one_of("SYNAPSE_SQL_AUTH", c.sql_auth, {"sql_login", "aad_sp", "aad_default", "aad_interactive", "synapse_token"})
        one_of("SYNAPSE_STORAGE_AUTH", c.sql_storage_auth, {"passthrough", "managed_identity", "sas"})
        if c.storage_mode != "adls":
            problems.append("  - serverless SQL needs CYBERLIFE_STORAGE_MODE=adls (it reads Azure storage)")
        if _ph(c.sql_server):
            need("SYNAPSE_WORKSPACE", c.workspace, "workspace name (or set SYNAPSE_SQL_SERVER)")
        if need_dw:
            if _ph(c.dw_server): need("SYNAPSE_WORKSPACE", c.workspace, "workspace name (the dedicated endpoint is <workspace>.sql.azuresynapse.net)")
            need("SYNAPSE_DEDICATED_POOL", c.pool, "name of the dedicated SQL pool (= its database name)")
            one_of("SYNAPSE_DW_LOAD_AUTH", c.dw_load_auth, {"auto", "storage_key", "sas", "managed_identity", "passthrough"})
            if c.dw_load_auth == "storage_key": need("AZURE_STORAGE_KEY", c.key, "SYNAPSE_DW_LOAD_AUTH=storage_key")
            if c.dw_load_auth == "sas": need("AZURE_STORAGE_SAS", c.sas, "SYNAPSE_DW_LOAD_AUTH=sas")
            if bool(c.subscription) != bool(c.resource_group):
                problems.append("  - AZURE_SUBSCRIPTION_ID / AZURE_RESOURCE_GROUP   set both (pool resume/pause) or neither")
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(c.sql_database)):
            problems.append(f"  - SYNAPSE_SQL_DATABASE      letters/digits/underscore only, got {c.sql_database!r}")
        if c.sql_auth == "sql_login":
            need("SYNAPSE_SQL_USER", c.sql_user, "SYNAPSE_SQL_AUTH=sql_login"); need("SYNAPSE_SQL_PASSWORD", c.sql_password, "SYNAPSE_SQL_AUTH=sql_login")
        if c.sql_auth == "aad_sp":
            need("AZURE_TENANT_ID", c.tenant, "SYNAPSE_SQL_AUTH=aad_sp"); need("AZURE_CLIENT_ID", c.client_id, "SYNAPSE_SQL_AUTH=aad_sp")
            need("AZURE_CLIENT_SECRET", c.client_secret, "SYNAPSE_SQL_AUTH=aad_sp")
        if c.sql_storage_auth == "sas" and need_sql: need("AZURE_STORAGE_SAS", c.sas, "SYNAPSE_STORAGE_AUTH=sas")
        if c.sql_storage_auth == "passthrough" and c.sql_auth == "sql_login":
            problems.append("  - SYNAPSE_STORAGE_AUTH=passthrough cannot be combined with SYNAPSE_SQL_AUTH=sql_login")
        if c.sql_backend == "pyodbc" and env == "synapse":
            problems.append("  - SYNAPSE_SQL_BACKEND=pyodbc is unavailable in Synapse Spark; use jdbc")
    if need_spark and os.name == "nt":
        hh = os.environ.get("HADOOP_HOME")
        if not hh or not os.path.isfile(os.path.join(hh, "bin", "winutils.exe")):
            problems.append("  - HADOOP_HOME              Windows needs %HADOOP_HOME%\\bin\\winutils.exe (+ hadoop.dll). Download a Hadoop 3.x winutils build, put it in e.g. C:\\hadoop\\bin and set HADOOP_HOME=C:\\hadoop")
    if problems:
        fail("Configuration is incomplete / inconsistent. Fix these (environment variables or .env) and re-run:\n" + "\n".join(problems))
    return env

def _check_packages(env, need_spark, need_sql):
    need = {"pandas": "pandas", "pyarrow": "pyarrow"}
    if need_spark: need["pyspark"] = "pyspark"
    if CFG.storage_mode == "adls":
        need["azure.storage.filedatalake"] = "azure-storage-file-datalake"; need["azure.core"] = "azure-core"
        if CFG.auth_mode == "service_principal" or (need_sql and CFG.sql_auth in ("aad_sp", "aad_default", "aad_interactive")):
            need["azure.identity"] = "azure-identity"
    if need_sql and CFG.sql_backend == "pyodbc": need["pyodbc"] = "pyodbc"
    missing = []
    for mod, pipname in need.items():
        try: importlib.import_module(mod)
        except Exception as e: missing.append((pipname, f"{type(e).__name__}: {e}"))
    if missing:
        fail("Missing / broken Python packages:\n" + "\n".join(f"  - {p}   ({err})" for p, err in missing)
             + "\nInstall with:  pip install " + " ".join(p for p, _ in missing) + ("   (Synapse: %pip install ...)" if env == "synapse" else ""))

# ======================================================================================================================
# Spark
# ======================================================================================================================
def _spark_storage_conf():
    c = CFG; a = f"{c.account}.dfs.core.windows.net"
    if c.auth_mode == "account_key":
        return {f"fs.azure.account.key.{a}": c.key}
    if c.auth_mode == "sas":
        return {f"fs.azure.account.auth.type.{a}": "SAS",
                f"fs.azure.sas.token.provider.type.{a}": "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider",
                f"fs.azure.sas.fixed.token.{a}": c.sas.lstrip("?")}
    if c.auth_mode == "service_principal":
        return {f"fs.azure.account.auth.type.{a}": "OAuth",
                f"fs.azure.account.oauth.provider.type.{a}": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
                f"fs.azure.account.oauth2.client.id.{a}": c.client_id,
                f"fs.azure.account.oauth2.client.secret.{a}": c.client_secret,
                f"fs.azure.account.oauth2.client.endpoint.{a}": f"https://login.microsoftonline.com/{c.tenant}/oauth2/token"}
    return {}

def _hadoop_azure_coord():
    if CFG.hadoop_azure: return CFG.hadoop_azure
    import glob, pyspark
    jars = glob.glob(os.path.join(os.path.dirname(pyspark.__file__), "jars", "hadoop-client-api-*.jar"))
    m = re.search(r"hadoop-client-api-(\d+\.\d+\.\d+)\.jar", jars[0]) if jars else None
    require(m, "Could not detect the Hadoop version bundled with pyspark - set HADOOP_AZURE_COORD (e.g. org.apache.hadoop:hadoop-azure:3.5.0).")
    return f"org.apache.hadoop:hadoop-azure:{m.group(1)}"

def _get_spark(env, need_sql):
    from pyspark.sql import SparkSession
    if env in ("synapse", "other"):
        existing = SparkSession.getActiveSession()
        if existing is not None:
            log(f"reusing the existing Spark session (env={env})")
            return existing
        require(env != "synapse", "No Spark session found. Attach the notebook to an Apache Spark pool.")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    if os.name == "nt" and os.environ.get("HADOOP_HOME"):
        os.environ["PATH"] = os.path.join(os.environ["HADOOP_HOME"], "bin") + os.pathsep + os.environ["PATH"]
    active = SparkSession.getActiveSession()
    if active is not None:
        log("stopping the Spark session that already exists so it restarts with this configuration", "WARN")
        active.stop()
    b = (SparkSession.builder.appName(f"cyberlife_{RUN_ID}").master(CFG.spark_master)
         .config("spark.driver.memory", CFG.spark_memory).config("spark.pyspark.python", sys.executable)
         .config("spark.sql.shuffle.partitions", "8").config("spark.ui.showConsoleProgress", "false"))
    pkgs = []
    if CFG.storage_mode == "adls": pkgs.append(_hadoop_azure_coord())
    if need_sql and CFG.sql_backend == "jdbc": pkgs.append(CFG.mssql_jdbc)
    if pkgs:
        log(f"Spark will download: {pkgs} (needs internet access to Maven Central)")
        b = b.config("spark.jars.packages", ",".join(pkgs))
    return b.getOrCreate()

def _spark_rm(ctx, rel):
    jvm = ctx.spark.sparkContext._jvm; hconf = ctx.spark.sparkContext._jsc.hadoopConfiguration()
    pth = jvm.org.apache.hadoop.fs.Path(ctx.lake.spark_uri(rel))
    fs = pth.getFileSystem(hconf)
    if fs.exists(pth): fs.delete(pth, True)

def _spark_exists(ctx, rel):
    jvm = ctx.spark.sparkContext._jvm; hconf = ctx.spark.sparkContext._jsc.hadoopConfiguration()
    pth = jvm.org.apache.hadoop.fs.Path(ctx.lake.spark_uri(rel))
    return pth.getFileSystem(hconf).exists(pth)

# ======================================================================================================================
# serverless SQL client (pyodbc or Spark-JVM JDBC)
# ======================================================================================================================
class SqlClient:
    AAD_SCOPE = "https://database.windows.net/.default"
    def __init__(self, ctx, dedicated=False):
        self.ctx, self._conns, self._token, self._ts = ctx, {}, None, 0
        c = CFG
        self.dedicated = dedicated
        self.server = c.dw_server if dedicated else (c.sql_server or f"{c.workspace}-ondemand.sql.azuresynapse.net")
        self.default_db = c.pool if dedicated else c.sql_database
    def token(self):
        if self._token and time.time() - self._ts < 2400: return self._token
        c = CFG
        if c.sql_auth == "synapse_token":
            from notebookutils import mssparkutils
            tok = mssparkutils.credentials.getToken("DW")
        else:
            from azure.identity import ClientSecretCredential, DefaultAzureCredential, InteractiveBrowserCredential
            cred = {"aad_sp": lambda: ClientSecretCredential(c.tenant, c.client_id, c.client_secret),
                    "aad_default": DefaultAzureCredential, "aad_interactive": InteractiveBrowserCredential}[c.sql_auth]()
            tok = cred.get_token(self.AAD_SCOPE).token
        self._token, self._ts = tok, time.time()
        return tok
    def _pyodbc_conn(self, db):
        if db in self._conns: return self._conns[db]
        import pyodbc
        c = CFG; drv = f"ODBC Driver {c.sql_odbc_version} for SQL Server"
        require(drv in pyodbc.drivers(), f"ODBC driver '{drv}' is not installed (found: {pyodbc.drivers()}). Install it, or set SYNAPSE_SQL_BACKEND=jdbc.")
        cs = f"Driver={{{drv}}};Server={self.server};Database={db};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=60;"
        if c.sql_auth == "sql_login":
            conn = pyodbc.connect(cs + f"UID={c.sql_user};PWD={c.sql_password};", autocommit=True)
        else:
            tb = self.token().encode("utf-16-le")
            conn = pyodbc.connect(cs, autocommit=True, attrs_before={1256: struct.pack(f"<I{len(tb)}s", len(tb), tb)})
        self._conns[db] = conn
        return conn
    def _run_pyodbc(self, sql, db):
        cur = self._pyodbc_conn(db).cursor(); cur.execute(sql)
        if cur.description is None: return None
        df = pd.DataFrame.from_records([tuple(r) for r in cur.fetchall()], columns=[d[0] for d in cur.description])
        for col in df.columns:
            if df[col].map(lambda v: type(v).__name__).eq("Decimal").any(): df[col] = df[col].astype(float)
        return df
    def _run_jdbc(self, sql, db):
        jvm = self.ctx.spark.sparkContext._jvm; c = CFG
        url = (f"jdbc:sqlserver://{self.server}:1433;database={db};encrypt=true;trustServerCertificate=false;"
               "hostNameInCertificate=*.sql.azuresynapse.net;loginTimeout=60;")
        props = jvm.java.util.Properties()
        if c.sql_auth == "sql_login": props.setProperty("user", c.sql_user); props.setProperty("password", c.sql_password)
        else: props.setProperty("accessToken", self.token())
        conn = jvm.com.microsoft.sqlserver.jdbc.SQLServerDriver().connect(url, props)
        require(conn is not None, "JDBC driver returned no connection (bad URL?)")
        try:
            st = conn.createStatement()
            if not st.execute(sql): return None
            rs = st.getResultSet(); md = rs.getMetaData(); n = md.getColumnCount()
            cols = [md.getColumnLabel(i + 1) for i in range(n)]; types = [md.getColumnTypeName(i + 1).lower() for i in range(n)]
            rows = []
            while rs.next(): rows.append([rs.getString(i + 1) for i in range(n)])
        finally:
            conn.close()
        df = pd.DataFrame(rows, columns=cols)
        for col, t in zip(cols, types):
            if t in {"int", "bigint", "smallint", "tinyint", "float", "real", "decimal", "numeric", "money"}: df[col] = pd.to_numeric(df[col])
        return df
    def run(self, sql, db=None):
        db = db or self.default_db; t = time.perf_counter()
        try:
            df = self._run_pyodbc(sql, db) if CFG.sql_backend == "pyodbc" else self._run_jdbc(sql, db)
        except PipelineError:
            raise
        except Exception as e:
            fail(f"SQL failed on [{db}] at {self.server}: {type(e).__name__}: {str(e)[:700]}\n--- statement ---\n{sql.strip()[:1500]}")
        log(f"SQL [{db}] {' '.join(sql.split())[:110]} -> {0 if df is None else len(df)} row(s), {time.perf_counter()-t:.1f}s", "DEBUG")
        return df
    def scalar(self, sql, db=None):
        df = self.run(sql, db)
        require(df is not None and len(df) == 1, f"expected exactly one row from: {' '.join(sql.split())[:120]}")
        v = df.iat[0, 0]
        return 0 if v is None or (isinstance(v, float) and v != v) else int(v)
    def close(self):
        for c in self._conns.values():
            try: c.close()
            except Exception: pass
        self._conns = {}

# ======================================================================================================================
# dedicated SQL pool lifecycle (Azure management REST API: state / resume / pause)
# ======================================================================================================================
class PoolManager:
    API = "2021-06-01"
    def __init__(self):
        c = CFG
        self.enabled = bool(c.subscription and c.resource_group and c.workspace and c.pool)
        self.url = (f"https://management.azure.com/subscriptions/{c.subscription}/resourceGroups/{c.resource_group}"
                    f"/providers/Microsoft.Synapse/workspaces/{c.workspace}/sqlPools/{c.pool}") if self.enabled else None
    def _headers(self):
        c = CFG
        from azure.identity import ClientSecretCredential, DefaultAzureCredential
        cred = ClientSecretCredential(c.tenant, c.client_id, c.client_secret) if (c.tenant and c.client_id and c.client_secret) else DefaultAzureCredential()
        return {"Authorization": f"Bearer {cred.get_token('https://management.azure.com/.default').token}", "Content-Type": "application/json"}
    def _call(self, method, suffix=""):
        import requests
        r = requests.request(method, f"{self.url}{suffix}?api-version={self.API}", headers=self._headers(), timeout=60)
        if r.status_code >= 300:
            fail(f"Azure management API {method} {suffix or '(pool)'} -> HTTP {r.status_code}: {r.text[:400]}\n"
                 "  The service principal needs Contributor (or Synapse SQL pool operator rights) on the workspace / resource group; check subscription id, resource group and pool name.")
        return r
    def state(self):
        require(self.enabled, "pool management needs AZURE_SUBSCRIPTION_ID and AZURE_RESOURCE_GROUP")
        return self._call("GET").json().get("properties", {}).get("status")
    def wait_for(self, wanted, timeout=900):
        t0 = time.time()
        while time.time() - t0 < timeout:
            st = self.state()
            if st == wanted: return st
            log(f"pool {CFG.pool} is {st}, waiting for {wanted} ...", "DEBUG"); time.sleep(15)
        fail(f"pool {CFG.pool} did not reach {wanted} within {timeout}s")
    def resume(self):
        log(f"resuming pool {CFG.pool} (takes a few minutes) ...")
        self._call("POST", "/resume"); self.wait_for("Online"); log(f"pool {CFG.pool} is Online")
    def pause(self):
        st = self.state()
        if st == "Paused": log(f"pool {CFG.pool} is already Paused"); return st
        log(f"pausing pool {CFG.pool} ...")
        self._call("POST", "/pause"); self.wait_for("Paused"); log(f"pool {CFG.pool} is Paused - compute billing has stopped")
        return "Paused"

# ======================================================================================================================
# the context object + connect()
# ======================================================================================================================
class Ctx:
    """Everything a notebook needs. Created by connect()."""
    def __init__(self):
        self.run_id = RUN_ID
        self.env = self.cfg = self.landing = self.lake = self.spark = self.sql = self.dw = self.pool = None
    def root(self, zone):          return CFG.roots[zone]
    def path(self, zone, *parts):  return P(CFG.roots[zone], *parts)
    def uri(self, zone, *parts):   return self.lake.spark_uri(self.path(zone, *parts))
    def close(self):
        if self.sql: self.sql.close()
        if self.dw: self.dw.close()
        if self.spark is not None and self.env == "local":
            self.spark.stop(); log("Spark session stopped")

def zone_root(zone): return CFG.roots[zone]

def connect(spark=True, sql=False, probe=True, dotenv=None, dw=False):
    """Validate configuration, prove connectivity (including WRITE access), start Spark and (optionally) serverless SQL."""
    global CFG
    used = load_dotenv(dotenv)
    CFG = _Cfg()
    ctx = Ctx(); ctx.cfg = CFG
    with step("Configuration"):
        log(f".env file: {used or 'none (environment variables only)'}")
        ctx.env = _validate(spark, sql, dw)
        _check_packages(ctx.env, spark, sql or dw)
        log(f"env={ctx.env} | storage={CFG.storage_mode} | auth={CFG.auth_mode if CFG.storage_mode == 'adls' else 'n/a'} | "
            f"spark={'yes' if spark else 'no'} | sql={'yes (' + CFG.sql_backend + '/' + CFG.sql_auth + ')' if sql else 'no'} | run_id={RUN_ID}")
    with step("Storage connection"):
        if CFG.storage_mode == "localfs":
            ctx.landing = LocalLake(CFG.local_base, CFG.container or "container"); ctx.lake = LocalLake(CFG.local_base, CFG.raw_container or "container")
        else:
            cred = _storage_credential()
            ctx.landing = AdlsLake(CFG.account, CFG.container, cred)
            ctx.lake = ctx.landing if CFG.raw_container == CFG.container else AdlsLake(CFG.account, CFG.raw_container, cred)
        ctx.landing.check(); ctx.lake.check()
        log(f"landing container: {ctx.landing.describe()}/{CFG.roots['landing']}")
        log(f"lake container   : {ctx.lake.describe()}  zones: " + ", ".join(f"{z}={CFG.roots[z]}" for z in ZONES if z != "landing"))
        if probe:
            p = P(CFG.roots["reports"], "_probe", f"{RUN_ID}.txt"); payload = uuid.uuid4().hex.encode()
            ctx.lake.write_bytes(p, payload, overwrite=True)
            require(ctx.lake.read_bytes(p) == payload, "storage write probe: read-back differs from what was written")
            ctx.lake.delete(p)
            log("storage WRITE + read + delete probe passed")
    if spark:
        with step("Spark"):
            from pyspark.sql import SparkSession
            ctx.spark = _get_spark(ctx.env, sql or dw)
            ctx.spark.sparkContext.setLogLevel("WARN")
            for k, v in {"spark.sql.ansi.enabled": "false", "spark.sql.legacy.timeParserPolicy": "CORRECTED", "spark.sql.session.timeZone": "UTC",
                         "spark.sql.execution.arrow.pyspark.enabled": "true", "spark.sql.execution.arrow.pyspark.fallback.enabled": "true",
                         "spark.sql.sources.partitionOverwriteMode": "dynamic",
                         "spark.sql.shuffle.partitions": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16")}.items():
                ctx.spark.conf.set(k, v)
            if CFG.storage_mode == "adls":
                h = ctx.spark.sparkContext._jsc.hadoopConfiguration()
                for k, v in _spark_storage_conf().items(): h.set(k, v)
            log(f"Spark {ctx.spark.version} | master={ctx.spark.sparkContext.master} | python worker={ctx.spark.sparkContext.pythonExec}")
            try:
                probe_rel = P(CFG.roots["reports"], "_probe", f"spark_{RUN_ID}")
                ctx.spark.range(3).write.mode("overwrite").parquet(ctx.lake.spark_uri(probe_rel))
                n = ctx.spark.read.parquet(ctx.lake.spark_uri(probe_rel)).count()
                _spark_rm(ctx, probe_rel)
            except PipelineError:
                raise
            except Exception as e:
                fail(f"Spark cannot write/read {ctx.lake.spark_uri(CFG.roots['reports'])}: {type(e).__name__}: {str(e)[:500]}\n"
                     "  local/other: is the hadoop-azure jar loaded (internet to Maven?) and are the credentials right?\n"
                     "  synapse: does your identity have 'Storage Blob Data Contributor' on the account?")
            require(n == 3, f"Spark write/read probe returned {n} rows, expected 3")
            log("Spark WRITE + read + delete probe passed")
    if sql:
        with step("Serverless SQL"):
            ctx.sql = SqlClient(ctx)
            info = ctx.sql.run("SELECT @@VERSION AS version, DB_NAME() AS db", db="master")
            log(f"connected to {ctx.sql.server} via {CFG.sql_backend}/{CFG.sql_auth}: {str(info.iat[0, 0]).splitlines()[0]}")
    if dw:
        with step("Dedicated SQL pool (warehouse)"):
            ctx.pool = PoolManager()
            if ctx.pool.enabled:
                st = ctx.pool.state()
                log(f"pool {CFG.pool} status: {st}")
                if st == "Paused":
                    require(CFG.pool_auto_resume, f"pool {CFG.pool} is Paused. Resume it (Synapse Studio > Manage > SQL pools) or set SYNAPSE_POOL_AUTO_RESUME=1.")
                    ctx.pool.resume()
                else:
                    require(st == "Online", f"pool {CFG.pool} is in state {st!r}; wait until it is Online.")
            else:
                log("AZURE_SUBSCRIPTION_ID / AZURE_RESOURCE_GROUP not set: cannot check or resume the pool automatically (it must be Online)", "WARN")
            ctx.dw = SqlClient(ctx, dedicated=True)
            try:
                info = ctx.dw.run("SELECT @@VERSION AS version, DB_NAME() AS db")
            except PipelineError as e:
                fail(str(e) + "\n  Dedicated pool checklist: pool is Online; your IP is in the workspace firewall; the login exists IN the pool database "
                     "(run once as workspace admin:  CREATE USER [<app name>] FROM EXTERNAL PROVIDER;  EXEC sp_addrolemember 'db_owner', '<app name>';)")
            log(f"connected to {ctx.dw.server} / database {CFG.pool}: {str(info.iat[0, 0]).splitlines()[0]}")
    log("CONNECTION CONFIRMED - all requested services reachable")
    return ctx

# ======================================================================================================================
# zone I/O helpers (verified reads / writes, json manifests)
# ======================================================================================================================
def read_zone(ctx, zone, entity, expect_rows=None):
    rel = ctx.path(zone, entity)
    require(_spark_exists(ctx, rel), f"{zone}/{entity} does not exist at {ctx.lake.spark_uri(rel)} - run the previous notebook first.")
    df = ctx.spark.read.parquet(ctx.lake.spark_uri(rel))
    n = df.count()
    require(n > 0, f"{zone}/{entity} is empty")
    if expect_rows is not None:
        require(n == expect_rows, f"{zone}/{entity}: {n:,} rows but {expect_rows:,} expected")
    log(f"read {zone}/{entity}: {n:,} rows x {len(df.columns)} cols")
    return df

def write_zone(ctx, df, zone, entity, partition_by=None, files=1):
    """Overwrite zone/entity with parquet, then read it back and verify the row count. Returns a manifest record."""
    uri = ctx.uri(zone, entity)
    n = df.count()
    if n == 0:                                   # an empty parquet dataset cannot be read back: remove any stale copy instead
        rm_zone(ctx, zone, entity)
        log(f"{zone}/{entity}: 0 rows - nothing written (stale copy removed if present)")
        return {"zone": zone, "entity": entity, "rows": 0, "columns": len(df.columns), "partition_by": partition_by or [], "path": ctx.path(zone, entity)}
    w = df.coalesce(files) if files else df
    wr = w.write.mode("overwrite")
    if partition_by: wr = wr.partitionBy(*partition_by)
    wr.parquet(uri)
    back = ctx.spark.read.parquet(uri)
    nb = back.count()
    require(nb == n, f"{zone}/{entity}: wrote {n:,} rows but Spark reads back {nb:,} from {uri}")
    require(set(back.columns) == set(df.columns), f"{zone}/{entity}: columns read back differ from columns written")
    log(f"wrote {zone}/{entity}: {n:,} rows, partition_by={partition_by or '-'}, verified by read-back")
    return {"zone": zone, "entity": entity, "rows": n, "columns": len(df.columns), "partition_by": partition_by or [], "path": ctx.path(zone, entity)}

def rm_zone(ctx, zone, entity=None):
    _spark_rm(ctx, ctx.path(zone, entity) if entity else ctx.path(zone))

def zone_exists(ctx, zone, entity=None):
    return _spark_exists(ctx, ctx.path(zone, entity) if entity else ctx.path(zone))

def write_json(ctx, rel, obj):
    ctx.lake.write_bytes(rel, json.dumps(obj, indent=2, default=str).encode(), overwrite=True)
    log(f"wrote {rel}")

def read_json(ctx, rel):
    require(ctx.lake.exists(rel), f"{rel} not found")
    return json.loads(ctx.lake.read_bytes(rel))

def latest_json(ctx, directory, prefix, hint=None):
    files = [f for f in ctx.lake.list_files(directory) if f["name"].startswith(prefix) and f["name"].endswith(".json")]
    require(files, f"no {prefix}*.json in {directory}" + (f". {hint}" if hint else ""))
    return read_json(ctx, files[-1]["path"]), files[-1]["path"]


# ======================================================================================================================
# source-system helpers: open the lake without Spark, read raw source files into Spark (everything as text), shared parsers
# ======================================================================================================================
def open_lakes(dotenv=None):
    """Storage only (no Spark, no SQL). Used by the source-system API mimic. Returns (landing_lake, lake)."""
    global CFG
    load_dotenv(dotenv)
    CFG = _Cfg()
    if CFG.storage_mode == "localfs":
        landing, lake = LocalLake(CFG.local_base, CFG.container or "container"), LocalLake(CFG.local_base, CFG.raw_container or "container")
    else:
        require(not _ph(CFG.account) and not _ph(CFG.container), "AZURE_STORAGE_ACCOUNT and AZURE_CONTAINER must be set (or use CYBERLIFE_STORAGE_MODE=localfs)")
        cred = _storage_credential()
        landing = AdlsLake(CFG.account, CFG.container, cred)
        lake = landing if CFG.raw_container == CFG.container else AdlsLake(CFG.account, CFG.raw_container, cred)
    landing.check(); lake.check()
    return landing, lake

def sp_strip(c):
    """Spark column: trim all whitespace (Unicode aware)."""
    from pyspark.sql import functions as F
    return F.regexp_replace(c, r"(?U)^\s+|\s+$", "")

def sp_iso_date(c):
    """Spark column: strict yyyy-MM-dd -> date, NULL otherwise (the one date parser notebooks 00b/01/02 share)."""
    from pyspark.sql import functions as F
    s_ = sp_strip(c.cast("string"))
    return F.when(s_.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(s_, "yyyy-MM-dd"))

def latest_ingest(ctx):
    """The ingest manifest written by notebook 00b (batch id, as-of date, per-entity files and row counts)."""
    return latest_json(ctx, ctx.path("raw", "_manifest"), "ingest_", hint="run notebook 00b_step_ingest_profile first")

def read_raw(ctx, entity, batch_id):
    """Read raw/<entity>/<batch_id>/ into Spark with EVERY column as string (typing is notebook 02's job). Extra columns are kept."""
    from pyspark.sql import types as T
    spec = SOURCE[entity]; d = ctx.path("raw", entity, batch_id)
    files = [f for f in (ctx.lake.try_list(d) or []) if f["name"].endswith("." + spec["fmt"])]
    require(files, f"raw/{entity}/{batch_id} has no .{spec['fmt']} files - run notebook 00b first")
    uris = [ctx.lake.spark_uri(f["path"]) for f in files]
    rd = ctx.spark.read
    if spec["fmt"] == "csv":
        df = rd.option("header", "true").option("mode", "PERMISSIVE").option("encoding", "UTF-8").csv(uris)
    elif spec["fmt"] == "json":
        df = rd.option("multiLine", "true").option("primitivesAsString", "true").json(uris)
    else:
        frames = []
        for f in files:
            x = pd.read_excel(io.BytesIO(ctx.lake.read_bytes(f["path"])), dtype=str, engine="openpyxl", keep_default_na=False)
            frames.append(x)
        pdf = pd.concat(frames, ignore_index=True).astype(object)
        pdf = pdf.where(pdf.map(lambda v: isinstance(v, str) and v != ""), None)
        df = ctx.spark.createDataFrame(pdf, schema=T.StructType([T.StructField(c, T.StringType(), True) for c in pdf.columns]))
    return df.select(*[c for c in df.columns])

# -*- coding: utf-8 -*-
"""
=====================================================================
 高等院校学生补考管理系统  (Python + Streamlit + MySQL)
=====================================================================
 数据库：bkxt        TiDB Cloud（gateway01.ap-southeast-1.prod.alicloud.tidbcloud.com:4000）
         建库脚本：sql/makeup_exam.sql
 依据  ：《高等院校学生补考管理系统分析与设计案例》
          三、系统设计（六）数据库结构设计（12 张业务表）
          + sys_user 登录表（登录模块补充）

 角色：admin=管理员  jwc=教务处  dept=院系  jys=教研室
 运行：streamlit run app.py
=====================================================================
"""

import hashlib
import json
import os
import queue
from contextlib import contextmanager
from datetime import date, datetime, time

import pandas as pd
import pymysql
import streamlit as st
from pymysql.cursors import DictCursor

# =====================================================================
# 一、全局配置
# =====================================================================

st.set_page_config(page_title="高校学生补考管理系统", page_icon="📝", layout="wide")

# 控件满宽：Streamlit 1.49 起 use_container_width 改为 width="stretch"，这里做版本兼容
_ST_VER = tuple(int(x) for x in st.__version__.split(".")[:2])
WIDE = {"width": "stretch"} if _ST_VER >= (1, 49) else {"use_container_width": True}

# 数据库连接参数：TiDB Cloud（走公网，必须 TLS 加密）
# 也可用环境变量覆盖，便于换机 / 换库部署
DB_CONFIG = dict(
    host=os.getenv("BKXT_HOST", "gateway01.ap-southeast-1.prod.alicloud.tidbcloud.com"),
    port=int(os.getenv("BKXT_PORT", "4000")),
    user=os.getenv("BKXT_USER", "3pEwn2jy96e3eyo.root"),
    password=os.getenv("BKXT_PASSWORD", "wG9uEoNKLgYrR9Um"),
    database=os.getenv("BKXT_DB", "bkxt"),
    charset="utf8mb4",
    cursorclass=DictCursor,
    connect_timeout=10,
)

# TiDB Cloud 公网强制 TLS：优先用 certifi 根证书校验证书链，
# 无 certifi 时退化为“加密但不校验证书”（仍可连接，安全性略降）。
try:
    import certifi
    DB_CONFIG["ssl"] = {"ca": certifi.where()}
except ImportError:
    DB_CONFIG["ssl"] = {}

# 字段中文名（用于表格表头与表单标签统一）
# 13 张数据表的中文名称，用于备份页与提示信息
TABLE_LABELS = {
    "department": "院系信息", "class_info": "班级信息", "student": "学生信息",
    "course": "课程信息", "classroom": "教室信息", "roomszjk": "教室过渡表",
    "exam_flag": "补考原因", "bk_flag": "补考备注", "bk_stud": "补考学生名单",
    "bk_clas": "班级补考安排", "bk_cour": "课程补考安排", "bk_times": "补考场次",
    "sys_user": "登录用户",
}

FIELD_LABELS = {
    "XH": "学号", "XM": "姓名", "BJMC": "班级名称",
    "YXBH": "院系编号", "YXMC": "院系名称",
    "KCBH": "课程编号", "KCMC": "课程名称",
    "LH": "楼号", "JSBH": "教室编号", "RNRS": "容纳人数",
    "BZBH": "标志编号", "BZMC": "标志名称",
    "CC": "场次", "KSSJ": "开始时间", "JSSJ": "结束时间",
    "RS": "人数", "BKCJ": "补考成绩", "KSBZ": "补考原因", "BKBZ": "补考标志",
    "BZ": "排考标志", "USERNAME": "用户名", "REAL_NAME": "用户名称",
    "ROLE": "角色", "JYS": "教研室", "STATUS": "状态",
    "JSRS": "已安排人数", "KSRQ": "补考日期",
}

ROLE_NAMES = {"admin": "管理员", "jwc": "教务处", "dept": "院系", "jys": "教研室"}

# 业务表清单（备份 / 恢复用，顺序已按外键依赖排好）
ALL_TABLES = [
    "department", "class_info", "student", "course", "classroom", "roomszjk",
    "exam_flag", "bk_flag", "bk_times", "bk_cour", "bk_stud", "bk_clas", "sys_user",
]


# =====================================================================
# 二、数据库访问层（每次操作独立连接，写操作自动 commit）
# =====================================================================

@contextmanager
def db_cursor(commit: bool = False):
    """
    获取游标的上下文管理器。
    连接取自连接池（同一时刻一个连接只被一个线程使用，用完归还）：
    MySQL 建连在 Windows 上要 2 秒左右，Streamlit 每次交互都会重跑脚本，
    若每次操作都新建连接，页面会明显卡顿。
    commit=True 时正常结束自动提交，异常自动回滚且该连接不再复用。
    """
    conn = _acquire_conn()
    try:
        with conn.cursor() as cur:
            yield cur
        if commit:
            conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        _release_conn(conn, reuse=False)       # 出错的连接直接丢弃
        raise
    else:
        _release_conn(conn, reuse=True)


@st.cache_resource
def _get_pool() -> queue.LifoQueue:
    """
    连接池必须用 cache_resource 挂在进程上。
    Streamlit 每次交互都会重新执行整个脚本，普通模块级变量会被重建，
    池子每次都是空的 —— 每次交互都会重新握手建连，白白增加延迟。
    """
    pool = queue.LifoQueue(maxsize=8)
    try:
        pool.put_nowait(pymysql.connect(**DB_CONFIG))   # 预热，省掉首次握手
    except Exception:
        pass                                            # 连不上交给 main() 统一提示
    return pool


def _acquire_conn():
    """从池中取一个可用连接，取不到（或已失效）就新建。"""
    pool = _get_pool()
    while True:
        try:
            conn = pool.get_nowait()
        except queue.Empty:
            return pymysql.connect(**DB_CONFIG)
        try:
            conn.ping(False)                   # 连接已断则抛异常，交由下面重建
            return conn
        except Exception:
            try:
                conn.close()
            except Exception:
                pass


def _release_conn(conn, reuse: bool = True):
    """归还连接；池满或连接异常则关闭。"""
    try:
        if reuse and conn.open:
            try:
                _get_pool().put_nowait(conn)
                return
            except queue.Full:
                pass
        conn.close()
    except Exception:
        pass


def query(sql: str, params=None) -> list:
    """执行查询，返回字典列表。"""
    with db_cursor() as cur:
        cur.execute(sql, params or ())
        return cur.fetchall()


def query_one(sql: str, params=None):
    """执行查询，返回单行（无结果返回 None）。"""
    rows = query(sql, params)
    return rows[0] if rows else None


def query_df(sql: str, params=None) -> pd.DataFrame:
    """执行查询，返回 DataFrame（保留列名，空结果也有列）。"""
    with db_cursor() as cur:
        cur.execute(sql, params or ())
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=cols) if rows else pd.DataFrame(columns=cols)


# 基础表：这些表被改动时，基础数据缓存必须失效
_BASE_TABLE_NAMES = ("department", "class_info", "course", "classroom",
                     "exam_flag", "bk_flag")


def execute(sql: str, params=None) -> int:
    """执行写操作并提交，返回影响行数；写入基础表则清掉基础数据缓存。"""
    with db_cursor(commit=True) as cur:
        rows = cur.execute(sql, params or ())
    low = sql.lower()
    if any(t in low for t in _BASE_TABLE_NAMES):
        _base_tables.clear()
    return rows


def executemany(sql: str, seq) -> int:
    """批量执行写操作并提交；写入基础表则清掉基础数据缓存。"""
    with db_cursor(commit=True) as cur:
        rows = cur.executemany(sql, seq)
    low = sql.lower()
    if any(t in low for t in _BASE_TABLE_NAMES):
        _base_tables.clear()
    return rows


def insert_row(table: str, data: dict) -> int:
    """按字典插入一行。"""
    cols = ", ".join(data.keys())
    marks = ", ".join(["%s"] * len(data))
    return execute(f"INSERT INTO {table} ({cols}) VALUES ({marks})", tuple(data.values()))


# =====================================================================
# 三、通用工具函数
# =====================================================================

def sha256(text: str) -> str:
    """计算 SHA-256 十六进制摘要（与 SQL 中 SHA2(明文,256) 等价）。"""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def flash(kind: str, msg: str):
    """暂存一条提示，供 st.rerun() 之后显示。"""
    st.session_state["_flash"] = (kind, msg)


def show_flash():
    """显示暂存的提示并清除。"""
    item = st.session_state.pop("_flash", None)
    if not item:
        return
    kind, msg = item
    {"success": st.success, "warning": st.warning,
     "error": st.error, "info": st.info}.get(kind, st.info)(msg)


def rename(df: pd.DataFrame) -> pd.DataFrame:
    """把英文字段名换成中文表头。"""
    return df.rename(columns={c: FIELD_LABELS.get(c, c) for c in df.columns})


# 代码列 → 对应字典表；展示与导出时统一翻成中文名称
_CODE_COLS = {"KSBZ": "exam_flag", "BKBZ": "bk_flag"}


def _fmt_col(s: pd.Series):
    """
    单列格式化，全部输出为文本，保证表格里不会出现 None/NaN 字样：
      时间列 → "2026-03-07 08:00"；整数值的列 → "78"；空值统一 → —
    说明：整列保持同一类型（object/str）才能被 Arrow 正常序列化。
    """
    if pd.api.types.is_datetime64_any_dtype(s):
        return [v.strftime("%Y-%m-%d %H:%M") if pd.notna(v) else "—" for v in s]
    if pd.api.types.is_float_dtype(s):
        vals = s.dropna()
        if len(vals) and all(float(v).is_integer() for v in vals):
            return [str(int(v)) if pd.notna(v) else "—" for v in s]     # 成绩、人数
        return [f"{v:.2f}" if pd.notna(v) else "—" for v in s]           # 比率、均值
    if pd.api.types.is_numeric_dtype(s):
        return [str(v) if pd.notna(v) else "—" for v in s]
    return [v if pd.notna(v) else "—" for v in s]


def prettify(df: pd.DataFrame) -> pd.DataFrame:
    """
    展示前的数据修饰（只影响显示与导出，不改库）：
      ① 补考原因(KSBZ)、补考备注(BKBZ) 由代码翻成名称，如 02 → 考试作弊
      ② 空值统一显示为 —，避免表格里出现一串 None
      ③ 时间列截到分钟，整数值列不带小数点
    """
    if df is None or df.empty:
        return df
    d = df.copy()
    for col, table in _CODE_COLS.items():
        if col not in d.columns:
            continue
        # 字典表只有几行，直接查即可；已翻译过的值（不在字典里）原样保留
        mapping = {r["BZBH"]: r["BZMC"] for r in query(f"SELECT BZBH, BZMC FROM {table}")}
        if mapping:
            d[col] = [mapping.get(str(v).strip(), v) if pd.notna(v) else None for v in d[col]]
    for col in d.columns:
        d[col] = _fmt_col(d[col])
    return d


def show_df(df: pd.DataFrame, height=None, empty_text="暂无数据"):
    """统一的中文表格展示：空表给提示，非空渲染为 dataframe。"""
    if df is None or df.empty:
        st.info(empty_text)
        return
    kwargs = {"hide_index": True, **WIDE}
    if height:
        kwargs["height"] = int(height)
    st.dataframe(rename(prettify(df)), **kwargs)


def csv_bytes(df: pd.DataFrame) -> bytes:
    """导出 CSV（utf-8-sig 保证 Excel 打开不乱码）。"""
    return rename(prettify(df)).to_csv(index=False).encode("utf-8-sig")


def parse_score(v):
    """把编辑表格里的成绩文本解析成整数；空值返回 None，非数字抛 ValueError。"""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    s = str(v).strip()
    if s == "" or s.lower() in ("none", "nan"):
        return None
    return int(float(s))


def to_int(v, default=None):
    """把 data_editor 的浮点/NaN 安全转成 int。"""
    try:
        if v is None or pd.isna(v):
            return default
        return int(v)
    except (TypeError, ValueError):
        return default


def to_none(v):
    """把 NaN / 空串转成 None，避免写库报错。"""
    if v is None:
        return None
    if isinstance(v, float) and pd.isna(v):
        return None
    if isinstance(v, str) and v.strip() == "":
        return None
    return v


@st.cache_data(ttl=600, show_spinner=False)
def _base_tables() -> dict:
    """
    一次性取回全部基础数据并缓存 10 分钟。
    把 7 张基础表用 UNION ALL 合成一条 SQL，一次往返取全；切页面时直接命中缓存。
    维护页写入基础表时会自动 clear（见 execute）。
    """
    rows = query(
        "SELECT 'classes' AS S, BJMC AS A, YXBH AS B, NULL AS C, NULL AS D, NULL AS E FROM class_info "
        "UNION ALL SELECT 'courses', KCBH, KCMC, YXBH, NULL, NULL FROM course "
        "UNION ALL SELECT 'reasons', BZBH, BZMC, NULL, NULL, NULL FROM exam_flag "
        "UNION ALL SELECT 'remarks', BZBH, BZMC, NULL, NULL, NULL FROM bk_flag "
        "UNION ALL SELECT 'times', CC, NULL, KSSJ, JSSJ, NULL FROM bk_times "
        "UNION ALL SELECT 'depts', YXBH, YXMC, NULL, NULL, NULL FROM department "
        "UNION ALL SELECT 'rooms', JSBH, LH, NULL, NULL, RNRS FROM classroom"
    )
    out = {k: [] for k in ("classes", "courses", "reasons", "remarks",
                           "times", "depts", "rooms")}

    def _dt(v):
        """UNION 后时间列可能被推断成字符串，统一转回 datetime。"""
        if v is None or isinstance(v, datetime):
            return v
        return pd.to_datetime(v).to_pydatetime()

    def _int(v):
        return None if v is None else int(v)

    for r in rows:
        s = r["S"]
        if s == "classes":
            out[s].append({"BJMC": r["A"], "YXBH": r["B"]})
        elif s == "courses":
            out[s].append({"KCBH": r["A"], "KCMC": r["B"], "YXBH": r["C"]})
        elif s in ("reasons", "remarks"):
            out[s].append({"BZBH": r["A"], "BZMC": r["B"]})
        elif s == "times":
            out[s].append({"CC": r["A"], "KSSJ": _dt(r["C"]), "JSSJ": _dt(r["D"])})
        elif s == "depts":
            out[s].append({"YXBH": r["A"], "YXMC": r["B"]})
        else:                                    # rooms
            out[s].append({"JSBH": r["A"], "LH": r["B"], "RNRS": _int(r["E"])})
    # UNION 不保证顺序，这里按编码排好，保证下拉框与表格顺序稳定
    out["classes"].sort(key=lambda r: r["BJMC"])
    out["courses"].sort(key=lambda r: r["KCBH"])
    out["times"].sort(key=lambda r: r["CC"])
    out["reasons"].sort(key=lambda r: r["BZBH"])
    out["remarks"].sort(key=lambda r: r["BZBH"])
    out["depts"].sort(key=lambda r: r["YXBH"])
    out["rooms"].sort(key=lambda r: r["JSBH"])
    return out


def get_flag_map() -> tuple:
    """取补考原因、补考备注两个代码表，返回 (代码→名称, 名称→代码)。"""
    base = _base_tables()
    return base["reasons"], base["remarks"]


# =====================================================================
# 四、登录与权限
# =====================================================================

def do_login(username: str, password: str):
    """校验账号密码，成功返回用户字典，失败返回 None。"""
    row = query_one(
        "SELECT ID, USERNAME, PWD, REAL_NAME, ROLE, YXBH, JYS, STATUS "
        "FROM sys_user WHERE USERNAME = %s",
        (username.strip(),),
    )
    if not row or row["STATUS"] != 1:
        return None
    if row["PWD"] != sha256(password):
        return None
    row.pop("PWD", None)
    return row


def render_login():
    """登录页。"""
    # 登录页浅绿色背景（仅作用于本页，登录后 rerun 即恢复默认背景）
    st.markdown(
        """
        <style>
            .stApp,
            [data-testid="stAppViewContainer"] {
                background-color: #E8F5E9;
            }
        </style>
        """,
        unsafe_allow_html=True,
    )
    st.markdown("<h2 style='text-align:center'>📝 高等院校学生补考管理系统</h2>",
                unsafe_allow_html=True)
    st.caption("请使用教务处或院系分配的账号登录")

    left, mid, right = st.columns([1, 1.2, 1])
    with mid:
        with st.form("login_form"):
            username = st.text_input("用户名", placeholder="如 admin")
            password = st.text_input("密码", type="password", placeholder="默认 123456")
            ok = st.form_submit_button("登 录", **WIDE)
            if ok:
                user = do_login(username, password)
                if user:
                    st.session_state["user"] = user
                    flash("success", f"登录成功，欢迎 {user['REAL_NAME']}")
                    st.rerun()
                else:
                    st.error("用户名或密码错误，或账号已停用")
        st.info("演示账号（密码均为 123456）：\n"
                "- admin 管理员　- jwc01 教务处\n"
                "- glxy 管理学院　- gl_jys01 信息管理教研室")


def render_sidebar(user: dict) -> str:
    """按角色渲染侧边栏，返回选中的功能名。"""
    role = user["ROLE"]
    st.sidebar.markdown(f"### 👤 {user['REAL_NAME']}")
    st.sidebar.caption(f"{ROLE_NAMES.get(role, role)}　单位代码：{user['YXBH']}")
    st.sidebar.divider()

    if role in ("admin", "jwc"):
        menu = [
            "🏠 首页 / 用户信息",
            "📥 补考名单录入",
            "🕐 安排补考场次",
            "🏫 安排补考教室",
            "✍️ 补考成绩录入",
            "🔍 补考安排查询",
            "📊 场次统计表",
            "📄 补考成绩报告单",
            "🧾 补考成绩通知单",
            "🏛️ 院系信息维护",
            "🏫 班级信息维护",
            "👨‍🎓 学生信息维护",
            "📚 课程信息维护",
            "🪑 教室信息维护",
            "⏰ 补考时间维护",
            "❓ 补考原因维护",
            "💬 补考备注维护",
            "🔄 信息交换（下发 / 合并）",
            "💾 数据备份 / 恢复",
        ]
    elif role == "dept":
        menu = [
            "🏠 首页 / 用户信息",
            "📥 补考名单录入",
            "✍️ 补考成绩录入",
            "🔍 补考安排查询",
            "📊 场次统计表",
            "📄 补考成绩报告单",
            "🧾 补考成绩通知单",
            "🔄 信息交换（下发 / 合并）",
        ]
    else:  # jys 教研室
        menu = [
            "🏠 首页 / 用户信息",
            "✍️ 补考成绩录入",
            "🔍 补考安排查询",
            "📄 补考成绩报告单",
            "🧾 补考成绩通知单",
        ]

    page = st.sidebar.radio("功能菜单", menu, label_visibility="collapsed")
    st.sidebar.divider()
    if st.sidebar.button("退出登录", **WIDE):
        st.session_state.pop("user", None)
        st.rerun()
    return page


def scoped_classes(user: dict) -> list:
    """按角色取可见班级（院系只看本院系），数据取自基础表缓存。"""
    rows = _base_tables()["classes"]
    if user["ROLE"] in ("admin", "jwc"):
        return [{"BJMC": r["BJMC"]} for r in rows]
    return [{"BJMC": r["BJMC"]} for r in rows if r["YXBH"] == user["YXBH"]]


def scoped_courses(user: dict) -> list:
    """按角色取可见课程：教研室再按 院系代码+教研室代码 精确到教研室。"""
    rows = _base_tables()["courses"]
    if user["ROLE"] == "jys":
        prefix = f"{user['YXBH']}{user['JYS']}"
        return [{"KCBH": r["KCBH"], "KCMC": r["KCMC"]} for r in rows
                if r["YXBH"] == user["YXBH"] and r["KCBH"].startswith(prefix)]
    if user["ROLE"] == "dept":
        return [{"KCBH": r["KCBH"], "KCMC": r["KCMC"]} for r in rows
                if r["YXBH"] == user["YXBH"]]
    return [{"KCBH": r["KCBH"], "KCMC": r["KCMC"]} for r in rows]


# =====================================================================
# 五、排考核心算法
# =====================================================================

def refresh_counts():
    """
    重算班级补考人数(bk_clas.RS)与课程补考人数(bk_cour.RS)。
    规则：考试作弊(KSBZ='02')的学生不参加正常补考，不计入人数。
    这里全部用批量语句完成，不再逐行 execute；
    同时避开部分数据库不支持的多表 DELETE / UPDATE ... JOIN 写法，用相关子查询实现。
    """
    # ① 班级-课程维度：删掉已无有效考生的行，刷新已有行人数，补上新增行
    execute("DELETE FROM bk_clas WHERE NOT EXISTS ("
            "  SELECT 1 FROM bk_stud s WHERE s.BJMC = bk_clas.BJMC"
            "    AND s.KCMC = bk_clas.KCMC AND s.KSBZ <> '02')")
    execute("UPDATE bk_clas SET RS = ("
            "  SELECT COUNT(*) FROM bk_stud s WHERE s.BJMC = bk_clas.BJMC"
            "    AND s.KCMC = bk_clas.KCMC AND s.KSBZ <> '02')")
    rows = query("SELECT BJMC, KCMC, COUNT(*) AS RS FROM bk_stud "
                 "WHERE KSBZ <> '02' GROUP BY BJMC, KCMC")
    exist = {(r["BJMC"], r["KCMC"]) for r in query("SELECT BJMC, KCMC FROM bk_clas")}
    add = [r for r in rows if (r["BJMC"], r["KCMC"]) not in exist]
    if add:
        execute("INSERT INTO bk_clas (BJMC, KCMC, RS) VALUES "
                + ", ".join(["(%s, %s, %s)"] * len(add)),
                tuple(v for r in add for v in (r["BJMC"], r["KCMC"], r["RS"])))

    # ② 课程维度：同样三步
    execute("DELETE FROM bk_cour WHERE NOT EXISTS ("
            "  SELECT 1 FROM bk_stud s WHERE s.KCMC = bk_cour.KCMC AND s.KSBZ <> '02')")
    execute("UPDATE bk_cour SET RS = ("
            "  SELECT COUNT(*) FROM bk_stud s WHERE s.KCMC = bk_cour.KCMC AND s.KSBZ <> '02')")
    crows = query("SELECT KCMC, COUNT(*) AS RS FROM bk_stud "
                  "WHERE KSBZ <> '02' GROUP BY KCMC")
    cexist = {r["KCMC"] for r in query("SELECT KCMC FROM bk_cour")}
    cadd = [r for r in crows if r["KCMC"] not in cexist]
    if cadd:
        execute("INSERT INTO bk_cour (KCMC, RS) VALUES "
                + ", ".join(["(%s, %s)"] * len(cadd)),
                tuple(v for r in cadd for v in (r["KCMC"], r["RS"])))


def build_conflict_graph() -> dict:
    """
    构建课程冲突图：两名学生若同时报考两门课程，则这两门课程不能排在同一场次。
    只统计有效考生（排除考试作弊）。
    """
    rows = query("SELECT KCMC, XH FROM bk_stud WHERE KSBZ <> '02'")
    course_students = {}
    for r in rows:
        course_students.setdefault(r["KCMC"], set()).add(r["XH"])

    conflict = {k: set() for k in course_students}
    names = list(course_students.keys())
    for i in range(len(names)):
        for j in range(i + 1, len(names)):
            a, b = names[i], names[j]
            if course_students[a] & course_students[b]:
                conflict[a].add(b)
                conflict[b].add(a)
    return conflict


def auto_arrange_sessions() -> tuple:
    """
    自动安排场次（贪心图着色）：
      ① 同一门课程安排在同一场次（一门课只落一个场次，天然满足）
      ② 同一学生多门课程不得冲突（冲突图着色）
      ③ 考试作弊学生不参加正常补考（不计入人数与冲突）
      ④ 场次来自补考时间维护，不足时提示
    返回 (成功课程数, 未能安排的课程名列表)
    """
    refresh_counts()
    times = [{"CC": t["CC"]} for t in _base_tables()["times"]]   # 走基础数据缓存
    if not times:
        return 0, ["（尚未在“补考时间维护”中建立任何场次）"]

    sessions = [t["CC"] for t in times]
    courses = query("SELECT KCMC, RS FROM bk_cour WHERE RS > 0 ORDER BY RS DESC, KCMC")
    conflict = build_conflict_graph()

    # 已安排的课程先占位，避免重排时把原有安排弄乱
    session_courses = {cc: set() for cc in sessions}
    for r in query("SELECT KCMC, CC FROM bk_cour WHERE CC IS NOT NULL"):
        if r["CC"] in session_courses:
            session_courses[r["CC"]].add(r["KCMC"])

    result, unplaced = {}, []
    for c in courses:
        kcmc = c["KCMC"]
        cur_cc = _current_cc(kcmc, session_courses)
        if cur_cc:                            # 已有场次且不冲突，沿用原安排
            result[kcmc] = cur_cc
            continue
        placed = False
        for cc in sessions:
            if conflict.get(kcmc, set()) & session_courses[cc]:
                continue                      # 与该场次已有课程存在共同考生 → 跳过
            session_courses[cc].add(kcmc)
            result[kcmc] = cc
            placed = True
            break
        if not placed:
            unplaced.append(kcmc)

    # 写回 bk_cour
    for kcmc, cc in result.items():
        execute("UPDATE bk_cour SET CC = %s, BZ = '1' WHERE KCMC = %s", (cc, kcmc))
    for kcmc in unplaced:
        execute("UPDATE bk_cour SET CC = NULL, BZ = '0' WHERE KCMC = %s", (kcmc,))

    sync_clas_session()
    return len(result), unplaced


def _current_cc(kcmc: str, session_courses: dict):
    """返回某课程当前所在场次编号（不在任何场次返回 None）。"""
    for cc, courses in session_courses.items():
        if kcmc in courses:
            return cc
    return None


def sync_clas_session():
    """班级-课程行的场次跟随课程场次；课程未排场次时班级行清空场次与教室。"""
    # 用相关子查询实现（兼容性更好，语义与 UPDATE ... JOIN 相同）
    execute("UPDATE bk_clas SET CC = ("
            "  SELECT o.CC FROM bk_cour o WHERE o.KCMC = bk_clas.KCMC)")
    execute("UPDATE bk_clas SET JSBH = NULL "
            "WHERE CC IS NULL AND JSBH IS NOT NULL")   # 未排场次则清空教室
    # 重算各场次人数：先清零再一条 SQL 相关子查询汇总
    execute("UPDATE bk_times SET RS = 0")
    execute("UPDATE bk_times t SET RS = ("
            "  SELECT COALESCE(SUM(c.RS), 0) FROM bk_clas c WHERE c.CC = t.CC)")


def auto_arrange_rooms() -> tuple:
    """
    自动安排教室（按场次分组，两轮放置）：
      ① 每个教室安排人数不超过容纳人数的一半
      ② 优先让每个班级-课程独占一间教室（先找该场次还空着的最小教室）
      ③ 教室不够时，才把多门课程并入同一教室，合并后仍不得超半
         （文档表 3 中 XX201 同一场次容纳“管理信息系统”与“数据库原理”即此情形）
      ④ 一个班级-课程行不拆散到多个教室
    返回 (成功行数, 未能安排的行数)
    """
    execute("UPDATE bk_clas SET JSBH = NULL")
    rooms = query("SELECT JSBH, RNRS FROM classroom ORDER BY RNRS")
    if not rooms:
        return 0, 0

    sessions = [r["CC"] for r in query(
        "SELECT DISTINCT CC FROM bk_clas WHERE CC IS NOT NULL ORDER BY CC")]
    used, ok, fail = {}, 0, 0
    pending = []          # (JSBH, BJMC, KCMC) 先攒着，最后一条 SQL 写完

    for cc in sessions:
        rows = query(
            "SELECT BJMC, KCMC, RS FROM bk_clas WHERE CC = %s ORDER BY RS DESC, BJMC",
            (cc,),
        )
        # 先按课程聚合成组：同一门课的多个班级尽量安排在同一间教室（与文档表 3 一致）
        groups = {}
        for r in rows:
            groups.setdefault(r["KCMC"], []).append(r)
        ordered = sorted(groups.items(),
                         key=lambda kv: -sum(x["RS"] for x in kv[1]))

        for kcmc, grp in ordered:
            total = sum(x["RS"] for x in grp)
            # 整组放进一间还空着的教室
            empty = [rm for rm in rooms
                     if used.get((cc, rm["JSBH"]), 0) == 0 and total <= rm["RNRS"] // 2]
            if empty:
                room = min(empty, key=lambda rm: rm["RNRS"])
                used[(cc, room["JSBH"])] = total
                for r in grp:
                    pending.append((room["JSBH"], r["BJMC"], r["KCMC"]))
                    ok += 1
                continue

            # 整组放不下，退化为逐个班级放置
            for r in grp:
                half_ok = [rm for rm in rooms
                           if used.get((cc, rm["JSBH"]), 0) + r["RS"] <= rm["RNRS"] // 2]
                free = [rm for rm in half_ok if used.get((cc, rm["JSBH"]), 0) == 0]
                if free:
                    best = min(free, key=lambda rm: rm["RNRS"])
                elif half_ok:
                    best = min(half_ok,
                               key=lambda rm: rm["RNRS"] - used.get((cc, rm["JSBH"]), 0))
                else:
                    best = None
                if best:
                    used[(cc, best["JSBH"])] = used.get((cc, best["JSBH"]), 0) + r["RS"]
                    pending.append((best["JSBH"], r["BJMC"], r["KCMC"]))
                    ok += 1
                else:
                    fail += 1

    # 统一落库：一条 CASE WHEN 更新所有行，避免逐行往返（公网约 0.5 秒/次）
    if pending:
        cases = " ".join(["WHEN BJMC = %s AND KCMC = %s THEN %s"] * len(pending))
        params = []
        for jsbh, bjmc, kcmc in pending:
            params += [bjmc, kcmc, jsbh]
        execute(f"UPDATE bk_clas SET JSBH = CASE {cases} ELSE JSBH END", params)

    rebuild_roomszjk()
    return ok, fail


def rebuild_roomszjk():
    """重建教室过渡表：记录每个教室已安排的补考总人数与容量。"""
    execute("DELETE FROM roomszjk")
    rows = query("SELECT JSBH, CAST(SUM(RS) AS SIGNED) AS C FROM bk_clas "
                 "WHERE JSBH IS NOT NULL GROUP BY JSBH")
    used = {r["JSBH"]: r["C"] for r in rows}
    rooms = _base_tables()["rooms"]
    if rooms:
        execute("INSERT INTO roomszjk (JSBH, RS, RNRS) VALUES "
                + ", ".join(["(%s, %s, %s)"] * len(rooms)),
                tuple(v for rm in rooms
                      for v in (rm["JSBH"], used.get(rm["JSBH"], 0), rm["RNRS"])))


def conflict_with_session(kcmc: str, cc: str) -> list:
    """手动排场次前校验：返回与该场次已有课程冲突的课程名列表。"""
    others = query(
        "SELECT b2.KCMC FROM bk_stud b1 JOIN bk_stud b2 ON b1.XH = b2.XH "
        "WHERE b1.KCMC = %s AND b2.KCMC <> %s AND b1.KSBZ <> '02' AND b2.KSBZ <> '02' "
        "GROUP BY b2.KCMC",
        (kcmc, kcmc),
    )
    if not others:
        return []
    names = [o["KCMC"] for o in others]
    marks = ", ".join(["%s"] * len(names))
    clash = query(
        f"SELECT KCMC FROM bk_cour WHERE CC = %s AND KCMC IN ({marks})",
        tuple([cc] + names),
    )
    return [c["KCMC"] for c in clash]


# =====================================================================
# 六、页面：首页 / 用户信息
# =====================================================================

def page_home(user: dict):
    st.subheader("🏠 首页 / 用户信息")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("当前用户", user["REAL_NAME"])
    c2.metric("角色", ROLE_NAMES.get(user["ROLE"], user["ROLE"]))
    c3.metric("单位代码", user["YXBH"])
    c4.metric("教研室", user["JYS"] or "—")

    dept = query_one("SELECT YXMC FROM department WHERE YXBH = %s", (user["YXBH"],))
    st.caption(f"所属单位：{dept['YXMC'] if dept else '未知'}")

    st.divider()
    st.markdown("**数据概览**")
    stat = query_one(
        "SELECT (SELECT COUNT(*) FROM student) AS 学生, "
        "       (SELECT COUNT(*) FROM bk_stud) AS 补考记录, "
        "       (SELECT COUNT(*) FROM bk_cour WHERE BZ = '1') AS 已排课程, "
        "       (SELECT COUNT(*) FROM bk_clas WHERE JSBH IS NOT NULL) AS 已排教室"
    )
    a, b, c, d = st.columns(4)
    a.metric("学生总数", stat["学生"])
    b.metric("补考记录", stat["补考记录"])
    c.metric("已排场次课程", stat["已排课程"])
    d.metric("已排教室班课", stat["已排教室"])


# =====================================================================
# 七、页面：补考名单录入
# =====================================================================

def page_entry_students(user: dict):
    st.subheader("📥 补考名单录入")
    st.caption("从学生成绩报告单中筛选出考试不及格、请假、旷考、重修补考等需参加补考的学生，"
               "登记其补考原因。同一学生同一课程只登记一次。")

    classes = scoped_classes(user)
    courses = scoped_courses(user)
    if not classes or not courses:
        st.warning("缺少班级或课程基础数据，请先在“基本信息维护”中建立。")
        return

    reasons, remarks = get_flag_map()
    r_map = {r["BZBH"]: r["BZMC"] for r in reasons}
    m_map = {r["BZBH"]: r["BZMC"] for r in remarks}

    c1, c2, c3 = st.columns(3)
    bjmc = c1.selectbox("班级", [c["BJMC"] for c in classes], key="ent_cls")
    kcmc = c2.selectbox("课程", [c["KCMC"] for c in courses], key="ent_crs")
    default_r = c3.selectbox("默认补考原因", list(r_map.keys()),
                             format_func=lambda k: f"{k} {r_map[k]}", key="ent_reason")

    # 待录入学生 = 本班学生 - 该课程已有补考记录的学生
    df = query_df(
        "SELECT s.XH, s.XM, s.BJMC FROM student s "
        "WHERE s.BJMC = %s AND s.XH NOT IN ("
        "  SELECT XH FROM bk_stud WHERE KCMC = %s) ORDER BY s.XH",
        (bjmc, kcmc),
    )
    if df.empty:
        st.success("该班级所有学生均已登记该课程的补考记录。")
        show_existing_records(bjmc, kcmc, r_map, m_map)
        return

    df.insert(0, "选择", False)
    df["补考原因"] = df["XH"].map(lambda _: r_map[default_r])
    df["补考备注"] = df["XH"].map(lambda _: "正常")

    edited = st.data_editor(
        rename(df),
        **WIDE, hide_index=True,
        column_config={
            "选择": st.column_config.CheckboxColumn("选择", width="small"),
            "补考原因": st.column_config.SelectboxColumn(
                "补考原因", options=[r_map[k] for k in r_map], required=True),
            "补考备注": st.column_config.SelectboxColumn(
                "补考备注", options=[m_map[k] for k in m_map], required=True),
        },
        disabled=["学号", "姓名", "班级名称"],
        key=f"ent_editor_{bjmc}_{kcmc}",
    )

    if st.button("✅ 确认输入", type="primary"):
        name2code_r = {v: k for k, v in r_map.items()}
        name2code_m = {v: k for k, v in m_map.items()}
        picked = edited[edited["选择"] == True]  # noqa: E712
        if picked.empty:
            st.error("请至少勾选一名学生。")
            return
        n = 0
        for _, row in picked.iterrows():
            try:
                insert_row("bk_stud", {
                    "XH": row["学号"], "KCMC": kcmc, "BJMC": row["班级名称"],
                    "BKCJ": None,
                    "KSBZ": name2code_r.get(row["补考原因"], default_r),
                    "BKBZ": name2code_m.get(row["补考备注"], "10"),
                })
                n += 1
            except pymysql.err.IntegrityError as e:
                st.warning(f"学号 {row['学号']} 录入失败：{e}")
        refresh_counts()
        flash("success", f"已录入 {n} 条补考记录：{bjmc} - {kcmc}")
        st.rerun()

    st.divider()
    show_existing_records(bjmc, kcmc, r_map, m_map)


def show_existing_records(bjmc, kcmc, r_map, m_map):
    """展示当前班级-课程已登记的补考名单。"""
    st.markdown(f"**已登记名单（{bjmc} - {kcmc}）**")
    df = query_df(
        "SELECT b.XH, s.XM, b.KSBZ, b.BKBZ, b.BKCJ FROM bk_stud b "
        "JOIN student s ON s.XH = b.XH WHERE b.BJMC = %s AND b.KCMC = %s ORDER BY b.XH",
        (bjmc, kcmc),
    )
    if df.empty:
        st.info("暂无记录")
        return
    # 代码翻成名称（其他页面统一显示中文，这里保持一致）
    df["KSBZ"] = df["KSBZ"].map(lambda v: r_map.get(v, v))
    df["BKBZ"] = df["BKBZ"].map(lambda v: m_map.get(v, v))
    show_df(df)


# =====================================================================
# 八、页面：安排补考场次
# =====================================================================

def page_arrange_session(user: dict):
    st.subheader("🕐 安排补考场次")
    st.caption("约束：同一门课程安排在同一场次（防泄题）；同一学生多门课程安排在不同场次；"
               "考试作弊学生不安排正常补考。")

    if st.button("🔄 重算补考人数"):
        refresh_counts()
        flash("success", "已按补考名单重算各班级、各课程的补考人数（已排除考试作弊学生）")
        st.rerun()

    df = query_df(
        "SELECT c.KCMC, c.RS, c.CC, t.KSSJ, t.JSSJ, c.BZ, "
        "       (SELECT COUNT(DISTINCT BJMC) FROM bk_clas WHERE KCMC = c.KCMC) AS 班级数 "
        "FROM bk_cour c LEFT JOIN bk_times t ON t.CC = c.CC ORDER BY c.CC, c.KCMC"
    )
    if not df.empty:
        df["BZ"] = df["BZ"].map(lambda v: "已排" if str(v) == "1" else "未排")
    show_df(df, empty_text="尚无补考课程数据，请先录入补考名单")

    st.divider()
    b1, b2 = st.columns(2)
    if b1.button("⚙️ 自动安排场次", type="primary", **WIDE):
        ok, unplaced = auto_arrange_sessions()
        if unplaced:
            st.error(f"已安排 {ok} 门课程；以下 {len(unplaced)} 门课程因场次不足或冲突无法安排："
                     f"{'、'.join(unplaced)}。请到“补考时间维护”增加场次。")
        else:
            flash("success", f"自动排场次完成，共安排 {ok} 门课程")
            st.rerun()

    if b2.button("↩️ 撤销全部场次", **WIDE):
        execute("UPDATE bk_cour SET CC = NULL, BZ = '0'")
        execute("UPDATE bk_clas SET CC = NULL, JSBH = NULL")
        execute("UPDATE bk_times SET RS = 0")
        execute("DELETE FROM roomszjk")
        flash("warning", "已撤销全部场次安排（教室安排同步清空）")
        st.rerun()

    st.divider()
    with st.expander("🔧 手动安排单门课程场次"):
        pending = query("SELECT KCMC FROM bk_cour WHERE RS > 0 ORDER BY KCMC")
        times = _base_tables()["times"]
        if not pending or not times:
            st.info("暂无可安排的课程或场次")
        else:
            c1, c2 = st.columns(2)
            k = c1.selectbox("课程", [p["KCMC"] for p in pending], key="as_course")
            ccopts = {t["CC"]: f"{t['CC']} 场　{t['KSSJ']:%m-%d %H:%M}~{t['JSSJ']:%H:%M}"
                      for t in times}
            cc = c2.selectbox("场次", list(ccopts.keys()),
                              format_func=lambda x: ccopts[x], key="as_cc")
            if st.button("安排", key="as_do"):
                clash = conflict_with_session(k, cc)
                if clash:
                    st.error(f"无法安排：该场次已有课程 {'、'.join(clash)}，"
                             f"与《{k}》存在共同考生，会造成同一学生时间冲突。")
                else:
                    execute("UPDATE bk_cour SET CC = %s, BZ = '1' WHERE KCMC = %s", (cc, k))
                    sync_clas_session()
                    flash("success", f"《{k}》已安排到 {cc} 场")
                    st.rerun()


# =====================================================================
# 九、页面：安排补考教室
# =====================================================================

def page_arrange_room(user: dict):
    st.subheader("🏫 安排补考教室")
    st.caption("约束：每个教室安排的补考人数不超过教室容纳人数的一半；"
               "一个教室同一场次可安排多门课程，人数累加后仍不得超半；"
               "同一班级-课程不拆散到多个教室。")

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**教室容量使用情况**")
        show_df(query_df(
            "SELECT z.JSBH, z.RS, z.RNRS, z.RNRS DIV 2 AS 容量上限 "
            "FROM roomszjk z JOIN classroom c ON c.JSBH = z.JSBH ORDER BY z.JSBH"))
    with c2:
        st.markdown("**尚未安排教室的班级-课程**")
        show_df(query_df(
            "SELECT BJMC, KCMC, RS, CC FROM bk_clas WHERE JSBH IS NULL ORDER BY CC, BJMC"))

    b1, b2 = st.columns(2)
    if b1.button("⚙️ 自动安排教室", type="primary", **WIDE):
        ok, fail = auto_arrange_rooms()
        if fail:
            st.error(f"已安排 {ok} 个班级-课程；{fail} 个因教室容量（不超过一半）不足无法安排，"
                     f"请增加教室或调整场次人数。")
        else:
            flash("success", f"自动排教室完成，共安排 {ok} 个班级-课程")
            st.rerun()
    if b2.button("↩️ 清空教室安排", **WIDE):
        execute("UPDATE bk_clas SET JSBH = NULL")
        execute("DELETE FROM roomszjk")
        flash("warning", "已清空全部教室安排")
        st.rerun()

    st.divider()
    st.markdown("**按场次查看教室分配**")
    df = query_df(
        "SELECT cl.CC, t.KSSJ, cl.JSBH, c.LH, c.RNRS, cl.BJMC, cl.KCMC, cl.RS "
        "FROM bk_clas cl LEFT JOIN bk_times t ON t.CC = cl.CC "
        "LEFT JOIN classroom c ON c.JSBH = cl.JSBH "
        "WHERE cl.CC IS NOT NULL ORDER BY cl.CC, cl.JSBH, cl.BJMC"
    )
    show_df(df, empty_text="尚无场次安排")

    with st.expander("🔧 手动指定教室"):
        rows = query("SELECT BJMC, KCMC, RS, CC FROM bk_clas WHERE CC IS NOT NULL ORDER BY CC, BJMC")
        rooms = query("SELECT JSBH, RNRS FROM classroom ORDER BY JSBH")
        if not rows or not rooms:
            st.info("请先安排场次并维护教室")
        else:
            opts = {f"{r['BJMC']}|{r['KCMC']}": r for r in rows}
            key = st.selectbox("班级-课程", list(opts.keys()), key="ar_row")
            jsbh = st.selectbox("教室", [r["JSBH"] for r in rooms], key="ar_room")
            if st.button("指定", key="ar_do"):
                row = opts[key]
                cap = next(r["RNRS"] for r in rooms if r["JSBH"] == jsbh) // 2
                used = query_one(
                    "SELECT COALESCE(SUM(RS), 0) AS U FROM bk_clas "
                    "WHERE CC = %s AND JSBH = %s AND NOT (BJMC = %s AND KCMC = %s)",
                    (row["CC"], jsbh, row["BJMC"], row["KCMC"]))
                if used["U"] + row["RS"] > cap:
                    st.error(f"超出容量：教室 {jsbh} 该场次已安排 {used['U']} 人，"
                             f"本次 {row['RS']} 人，合计超过上限 {cap} 人（容纳人数的一半）。")
                else:
                    execute("UPDATE bk_clas SET JSBH = %s WHERE BJMC = %s AND KCMC = %s",
                            (jsbh, row["BJMC"], row["KCMC"]))
                    rebuild_roomszjk()
                    flash("success", f"{row['BJMC']} - {row['KCMC']} 已安排到 {jsbh}")
                    st.rerun()


# =====================================================================
# 十、页面：补考成绩录入
# =====================================================================

def page_entry_scores(user: dict):
    st.subheader("✍️ 补考成绩录入")
    st.caption("教师阅卷后录入补考成绩与补考备注；补考成绩留空表示尚未录入（未考或未阅卷）。")

    classes = scoped_classes(user)
    courses = scoped_courses(user)
    if not classes or not courses:
        st.warning("缺少班级或课程基础数据。")
        return

    reasons, remarks = get_flag_map()
    r_map = {r["BZBH"]: r["BZMC"] for r in reasons}
    m_map = {r["BZBH"]: r["BZMC"] for r in remarks}

    c1, c2, c3 = st.columns(3)
    cls_opts = ["全部"] + [c["BJMC"] for c in classes]
    crs_opts = ["全部"] + [c["KCMC"] for c in courses]
    bjmc = c1.selectbox("班级", cls_opts, key="sc_cls")
    kcmc = c2.selectbox("课程", crs_opts, key="sc_crs")
    only_todo = c3.checkbox("只看未录入成绩", value=True, key="sc_todo")

    sql = ("SELECT b.XH, s.XM, b.BJMC, b.KCMC, b.BKCJ, b.KSBZ, b.BKBZ "
           "FROM bk_stud b JOIN student s ON s.XH = b.XH WHERE 1 = 1")
    params = []
    if bjmc != "全部":
        sql += " AND b.BJMC = %s"
        params.append(bjmc)
    if kcmc != "全部":
        sql += " AND b.KCMC = %s"
        params.append(kcmc)
    if user["ROLE"] == "jys":
        sql += " AND b.KCMC IN (SELECT KCMC FROM course WHERE YXBH = %s AND KCBH LIKE %s)"
        params += [user["YXBH"], f"{user['YXBH']}{user['JYS']}%"]
    elif user["ROLE"] == "dept":
        sql += " AND b.BJMC IN (SELECT BJMC FROM class_info WHERE YXBH = %s)"
        params.append(user["YXBH"])
    if only_todo:
        sql += " AND b.BKCJ IS NULL"
    sql += " ORDER BY b.BJMC, b.KCMC, b.XH"

    df = query_df(sql, params)
    if df.empty:
        st.info("没有符合条件的待录入记录。可取消“只看未录入成绩”查看全部。")
        return

    # work 保留原始代码值用于比对，disp 换成中文原因/备注列展示
    work = df.reset_index(drop=True)
    work["补考原因"] = work["KSBZ"].map(lambda v: r_map.get(v, v))
    work["补考备注"] = work["BKBZ"].map(lambda v: m_map.get(v, "正常"))
    # 成绩按文本存放：空白单元格比数字列的 "None" 占位更直观，保存时再校验数字
    work["BKCJ"] = ["" if pd.isna(v) else str(int(v)) for v in work["BKCJ"]]
    disp = work.drop(columns=["KSBZ", "BKBZ"])

    st.caption(f"共 {len(disp)} 条记录，修改后点击“保存成绩”。")
    edited = st.data_editor(
        rename(disp),
        **WIDE, hide_index=True,
        column_config={
            "补考成绩": st.column_config.TextColumn(
                "补考成绩", help="填 0~100 的整数；留空表示未录入"),
            "补考备注": st.column_config.SelectboxColumn(
                "补考备注", options=[m_map[k] for k in m_map], required=True),
        },
        disabled=["学号", "姓名", "班级名称", "课程名称", "补考原因"],
        key="score_editor",
    )

    if st.button("💾 保存成绩", type="primary"):
        name2code_m = {v: k for k, v in m_map.items()}
        # 用“学号+课程”定位原值，避免表格行顺序变化导致写错记录
        old_map = {(r["XH"], r["KCMC"]): (parse_score(r["BKCJ"]), r["BKBZ"])
                   for _, r in work.iterrows()}
        changed = 0
        for i in range(len(edited)):
            row = edited.iloc[i]
            xh, kcmc = row["学号"], row["课程名称"]
            old_score, old_remark = old_map.get((xh, kcmc), (None, "10"))
            try:
                new_score = parse_score(row["补考成绩"])
            except ValueError:
                st.error(f"学号 {xh}　课程 {kcmc} 的成绩「{row['补考成绩']}」不是有效数字，"
                         "请填 0~100 的整数或留空。")
                return
            new_remark = name2code_m.get(row["补考备注"], "10")
            if new_score != old_score or new_remark != old_remark:
                if new_score is not None and not (0 <= new_score <= 100):
                    st.error(f"学号 {xh} 的成绩必须在 0~100 之间")
                    return
                execute("UPDATE bk_stud SET BKCJ = %s, BKBZ = %s WHERE XH = %s AND KCMC = %s",
                        (new_score, new_remark, xh, kcmc))
                changed += 1
        if changed:
            flash("success", f"已保存 {changed} 条补考成绩")
            st.rerun()
        else:
            st.info("没有检测到修改。")


# =====================================================================
# 十一、页面：补考安排查询
# =====================================================================

def page_query_arrange(user: dict):
    st.subheader("🔍 补考安排查询")
    classes = scoped_classes(user)
    courses = scoped_courses(user)
    times = _base_tables()["times"]

    c1, c2, c3, c4 = st.columns(4)
    bjmc = c1.selectbox("班级", ["全部"] + [c["BJMC"] for c in classes], key="qa_cls")
    kcmc = c2.selectbox("课程", ["全部"] + [c["KCMC"] for c in courses], key="qa_crs")
    ccopts = ["全部"] + [t["CC"] for t in times]
    cc = c3.selectbox("场次", ccopts, key="qa_cc")
    xh = c4.text_input("学号（模糊）", key="qa_xh")

    sql = ("SELECT s.XH, s.XM, b.BJMC, b.KCMC, b.KSBZ, t.CC, t.KSSJ, t.JSSJ, "
           "       c.LH, cl.JSBH, b.BKCJ "
           "FROM bk_stud b "
           "JOIN student s ON s.XH = b.XH "
           "LEFT JOIN bk_clas cl ON cl.BJMC = b.BJMC AND cl.KCMC = b.KCMC "
           "LEFT JOIN bk_times t ON t.CC = cl.CC "
           "LEFT JOIN classroom c ON c.JSBH = cl.JSBH "
           "WHERE 1 = 1")
    params = []
    if bjmc != "全部":
        sql += " AND b.BJMC = %s"; params.append(bjmc)
    if kcmc != "全部":
        sql += " AND b.KCMC = %s"; params.append(kcmc)
    if cc != "全部":
        sql += " AND cl.CC = %s"; params.append(cc)
    if xh.strip():
        sql += " AND s.XH LIKE %s"; params.append(f"%{xh.strip()}%")
    if user["ROLE"] == "dept":
        sql += " AND b.BJMC IN (SELECT BJMC FROM class_info WHERE YXBH = %s)"
        params.append(user["YXBH"])
    elif user["ROLE"] == "jys":
        sql += " AND b.KCMC IN (SELECT KCMC FROM course WHERE YXBH = %s AND KCBH LIKE %s)"
        params += [user["YXBH"], f"{user['YXBH']}{user['JYS']}%"]
    sql += " ORDER BY t.KSSJ, cl.JSBH, s.XH"

    df = query_df(sql, params)
    show_df(df, empty_text="没有符合条件的补考安排")

    if df.empty:
        return

    st.caption("导出说明：班级补考安排与补考通知单只导出已排定时间地点的记录（时间与考场非空）。")
    d1, d2, d3 = st.columns(3)
    d1.download_button("⬇️ 导出班级补考安排", csv_bytes(df),
                       file_name="班级补考安排.csv", mime="text/csv",
                       **WIDE)
    notice = df.dropna(subset=["KSSJ", "JSBH"])[
        ["XH", "XM", "BJMC", "KCMC", "KSBZ", "KSSJ", "JSSJ", "JSBH"]]
    d2.download_button("⬇️ 导出补考通知单", csv_bytes(notice),
                       file_name="补考通知单.csv", mime="text/csv",
                       **WIDE)
    room = df.dropna(subset=["JSBH"])[
        ["CC", "KSSJ", "JSSJ", "JSBH", "KCMC", "BJMC", "XH", "XM"]]
    d3.download_button("⬇️ 导出考场明细", csv_bytes(room),
                       file_name="考场安排明细.csv", mime="text/csv",
                       **WIDE)


# =====================================================================
# 十二、页面：场次统计表
# =====================================================================

def page_session_stat(user: dict):
    st.subheader("📊 场次统计表")
    st.caption("按场次统计各班各课程补考人数与占用教室，供教务处下发与巡考使用。")

    df = query_df(
        "SELECT t.CC, t.KSSJ, t.JSSJ, cl.JSBH, c.LH, c.RNRS, cl.BJMC, cl.KCMC, cl.RS "
        "FROM bk_times t "
        "LEFT JOIN bk_clas cl ON cl.CC = t.CC "
        "LEFT JOIN classroom c ON c.JSBH = cl.JSBH "
        "ORDER BY t.CC, cl.JSBH, cl.BJMC"
    )
    if df.empty:
        st.info("尚无场次数据")
        return

    show_df(df)
    st.divider()
    st.markdown("**按场次汇总**")
    summary = df.groupby(["CC", "KSSJ", "JSSJ"], dropna=False).agg(
        课程数=("KCMC", "nunique"), 班级数=("BJMC", "nunique"), 总人数=("RS", "sum")
    ).reset_index()
    show_df(summary)
    st.download_button("⬇️ 导出场次统计表", csv_bytes(summary),
                       file_name="场次统计表.csv", mime="text/csv")


# =====================================================================
# 十三、页面：补考成绩报告单 / 补考成绩通知单
# =====================================================================

def page_score_report(user: dict):
    st.subheader("📄 补考成绩报告单")
    st.caption("按学生输出其全部补考课程的成绩与结果，等同于向学生出具的成绩报告单。"
               "注：数据库结构未设学年/学期字段，此处以“场次/考试时间”标识批次。")

    classes = scoped_classes(user)
    c1, c2 = st.columns([2, 1])
    bjmc = c1.selectbox("班级", [c["BJMC"] for c in classes], key="sr_cls")
    students = query("SELECT XH, XM FROM student WHERE BJMC = %s ORDER BY XH", (bjmc,))
    if not students:
        st.info("该班级暂无学生")
        return
    opts = {f"{s['XH']}　{s['XM']}": s["XH"] for s in students}
    who = c2.selectbox("学生", list(opts.keys()), key="sr_stu")
    xh = opts[who]

    df = query_df(
        "SELECT b.KCMC, t.CC, t.KSSJ, t.JSSJ, b.BKCJ, b.BKBZ, b.KSBZ "
        "FROM bk_stud b "
        "LEFT JOIN bk_clas cl ON cl.BJMC = b.BJMC AND cl.KCMC = b.KCMC "
        "LEFT JOIN bk_times t ON t.CC = cl.CC "
        "WHERE b.XH = %s ORDER BY t.KSSJ, b.KCMC", (xh,)
    )
    if df.empty:
        st.info("该学生暂无补考记录")
        return

    # 结果判定：成绩 >=60 通过；未录入按备注说明
    def judge(r):
        if r["BKCJ"] is None or pd.isna(r["BKCJ"]):
            return {"11": "补考请假", "12": "补考作弊", "13": "补考旷考"}.get(r["BKBZ"], "未录入")
        return "通过" if int(r["BKCJ"]) >= 60 else "未通过"

    df["结果"] = df.apply(judge, axis=1)
    stu = query_one("SELECT s.XH, s.XM, s.BJMC, d.YXMC FROM student s "
                    "JOIN class_info c ON c.BJMC = s.BJMC "
                    "JOIN department d ON d.YXBH = c.YXBH WHERE s.XH = %s", (xh,))
    st.markdown(f"**{stu['XM']}（{stu['XH']}　{stu['BJMC']}　{stu['YXMC']}）**")
    show_df(df[["KCMC", "CC", "KSSJ", "BKCJ", "结果"]])
    st.download_button("⬇️ 导出补考成绩报告单", csv_bytes(df),
                       file_name=f"补考成绩报告单_{xh}.csv", mime="text/csv")


def page_score_notice(user: dict):
    st.subheader("🧾 补考成绩通知单")
    st.caption("按班级-课程输出补考成绩，并筛出补考不及格学生名单报教务科。")

    classes = scoped_classes(user)
    courses = scoped_courses(user)
    if not classes or not courses:
        st.warning("缺少班级或课程基础数据。")
        return

    c1, c2 = st.columns(2)
    bjmc = c1.selectbox("班级", [c["BJMC"] for c in classes], key="sn_cls")
    # 课程只列出该班级确实登记过补考的课程，避免选中一个没有记录的空组合
    allowed = {c["KCMC"] for c in courses}
    cls_courses = [r["KCMC"] for r in query(
        "SELECT DISTINCT KCMC FROM bk_stud WHERE BJMC = %s ORDER BY KCMC", (bjmc,))
        if r["KCMC"] in allowed]
    if not cls_courses:
        c2.warning("该班级暂无补考记录")
        st.info(f"班级「{bjmc}」还没有登记补考名单，请先到「📥 补考名单录入」中登记。")
        return
    kcmc = c2.selectbox("课程", cls_courses, key="sn_crs")

    df = query_df(
        "SELECT b.XH, s.XM, b.BKCJ, b.BKBZ, b.KSBZ FROM bk_stud b "
        "JOIN student s ON s.XH = b.XH WHERE b.BJMC = %s AND b.KCMC = %s ORDER BY b.XH",
        (bjmc, kcmc)
    )
    if df.empty:
        st.info("该班级-课程暂无补考记录")
        return

    reasons, remarks = get_flag_map()
    r_map = {r["BZBH"]: r["BZMC"] for r in reasons}
    m_map = {r["BZBH"]: r["BZMC"] for r in remarks}
    df["补考原因"] = df["KSBZ"].map(lambda v: r_map.get(v, v))
    df["补考备注"] = df["BKBZ"].map(lambda v: m_map.get(v, v))
    df["是否通过"] = df["BKCJ"].map(
        lambda v: "未录入" if v is None or pd.isna(v) else ("及格" if int(v) >= 60 else "不及格"))
    out = df[["XH", "XM", "BKCJ", "是否通过", "补考原因", "补考备注"]]

    st.markdown(f"**{bjmc}　{kcmc}**　共 {len(out)} 人，"
                f"及格 {int((out['是否通过'] == '及格').sum())} 人，"
                f"不及格 {int((out['是否通过'] == '不及格').sum())} 人")
    show_df(out)

    fail = out[out["是否通过"].isin(["不及格", "未录入"])]
    st.divider()
    st.markdown("**补考不及格学生名单（报教务科，供学籍处理）**")
    show_df(fail, empty_text="本次无不及格学生")

    d1, d2 = st.columns(2)
    d1.download_button("⬇️ 导出补考成绩通知单", csv_bytes(out),
                       file_name=f"补考成绩通知单_{bjmc}_{kcmc}.csv", mime="text/csv",
                       **WIDE)
    d2.download_button("⬇️ 导出不及格名单", csv_bytes(fail),
                       file_name=f"补考不及格名单_{bjmc}_{kcmc}.csv", mime="text/csv",
                       **WIDE)


# =====================================================================
# 十四、通用增删改查（基本信息维护）
# =====================================================================

def _opts_department():
    return [(r["YXBH"], f"{r['YXBH']} {r['YXMC']}") for r in _base_tables()["depts"]]


def _opts_class():
    return [(r["BJMC"], r["BJMC"]) for r in _base_tables()["classes"]]


CRUD_DEFS = {
    "🏛️ 院系信息维护": {
        "table": "department", "title": "🏛️ 院系信息维护", "pk": "YXBH",
        "desc": "院系编号 2 位，00 为教务处，01～15 为各二级学院（系/部）。",
        "fields": [
            {"name": "YXBH", "label": "院系编号", "type": "text", "max": 2},
            {"name": "YXMC", "label": "院系名称", "type": "text", "max": 40},
        ],
        "order": "YXBH",
    },
    "🏫 班级信息维护": {
        "table": "class_info", "title": "🏫 班级信息维护", "pk": "BJMC",
        "desc": "班级名称全局唯一，作为学生与补考名单的归属依据。",
        "fields": [
            {"name": "BJMC", "label": "班级名称", "type": "text", "max": 8},
            {"name": "YXBH", "label": "所属院系", "type": "select", "options": _opts_department},
        ],
        "order": "BJMC",
        "query": "SELECT c.BJMC, c.YXBH, d.YXMC FROM class_info c "
                 "LEFT JOIN department d ON d.YXBH = c.YXBH ORDER BY c.BJMC",
    },
    "👨‍🎓 学生信息维护": {
        "table": "student", "title": "👨‍🎓 学生信息维护", "pk": "XH",
        "desc": "学号 10 位：1~4 位入学年 + 5~6 位院系代码 + 7 位层次 + 8~10 位顺序码。",
        "fields": [
            {"name": "XH", "label": "学号", "type": "text", "max": 10},
            {"name": "XM", "label": "姓名", "type": "text", "max": 8},
            {"name": "BJMC", "label": "所属班级", "type": "select", "options": _opts_class},
        ],
        "order": "XH",
    },
    "📚 课程信息维护": {
        "table": "course", "title": "📚 课程信息维护", "pk": "KCBH",
        "desc": "课程编号 7 位三级编码：1~2 位开课院系 + 3~4 位教研室 + 5~7 位顺序码；"
                "课程名称全局唯一。",
        "fields": [
            {"name": "KCBH", "label": "课程编号", "type": "text", "max": 10},
            {"name": "KCMC", "label": "课程名称", "type": "text", "max": 30},
            {"name": "YXBH", "label": "开课院系", "type": "select", "options": _opts_department},
        ],
        "order": "KCBH",
    },
    "🪑 教室信息维护": {
        "table": "classroom", "title": "🪑 教室信息维护", "pk": "JSBH",
        "desc": "排考时每个教室最多安排其容纳人数的一半。",
        "fields": [
            {"name": "JSBH", "label": "教室编号", "type": "text", "max": 8},
            {"name": "LH", "label": "楼号", "type": "text", "max": 4},
            {"name": "RNRS", "label": "容纳人数", "type": "int", "min": 2},
        ],
        "order": "JSBH",
    },
    "⏰ 补考时间维护": {
        "table": "bk_times", "title": "⏰ 补考时间维护", "pk": "CC",
        "desc": "场次 2 位代码（01～99）。自动排场次按场次顺序依次分配。",
        "fields": [
            {"name": "CC", "label": "场次", "type": "text", "max": 2},
            {"name": "KSSJ", "label": "开始时间", "type": "datetime"},
            {"name": "JSSJ", "label": "结束时间", "type": "datetime"},
            {"name": "RS", "label": "人数（自动统计）", "type": "int", "min": 0},
        ],
        "order": "CC",
    },
    "❓ 补考原因维护": {
        "table": "exam_flag", "title": "❓ 补考原因维护", "pk": "BZBH",
        "desc": "补考原因代码：00 不及格、01 请假、02 作弊、03 旷考、04 重修补考、"
                "05 毕业前补考、06 结业后补考。",
        "fields": [
            {"name": "BZBH", "label": "标志编号", "type": "text", "max": 2},
            {"name": "BZMC", "label": "标志名称", "type": "text", "max": 8},
        ],
        "order": "BZBH",
    },
    "💬 补考备注维护": {
        "table": "bk_flag", "title": "💬 补考备注维护", "pk": "BZBH",
        "desc": "补考备注代码：10 正常、11 补考请假、12 补考作弊、13 考试旷考。",
        "fields": [
            {"name": "BZBH", "label": "标志编号", "type": "text", "max": 2},
            {"name": "BZMC", "label": "标志名称", "type": "text", "max": 8},
        ],
        "order": "BZBH",
    },
}


def _menu_key(label: str) -> str:
    """把“🏛️ 院系信息维护”这类菜单标签还原成功能名“院系信息维护”。"""
    parts = label.split(" ", 1)
    return parts[1].strip() if len(parts) == 2 else label.strip()


# 功能名 → 配置，用于按菜单选中项找到对应的维护页
CRUD_BY_NAME = {_menu_key(k): v for k, v in CRUD_DEFS.items()}


def render_field(f: dict, cur, key_prefix: str):
    """渲染单个字段的输入控件并返回输入值。"""
    key = f"{key_prefix}_{f['name']}"
    t = f["type"]
    if t == "text":
        return st.text_input(f["label"], value=cur or "", max_chars=f.get("max"), key=key).strip()
    if t == "int":
        mn = int(f.get("min", 0))
        base = mn if cur is None else max(int(cur), mn)
        return int(st.number_input(f["label"], value=base, step=1,
                                   min_value=mn, key=key))
    if t == "select":
        opts = f["options"]()
        if not opts:
            st.warning(f"{f['label']} 无可选项，请先维护对应的基础数据")
            return None
        vals = [o[0] for o in opts]
        labels = [o[1] for o in opts]
        idx = vals.index(cur) if cur in vals else 0
        i = st.selectbox(f["label"], range(len(vals)), index=idx,
                         format_func=lambda i: labels[i], key=key)
        return vals[i]
    if t == "datetime":
        d = cur.date() if isinstance(cur, datetime) else (cur or date.today())
        tm = cur.time() if isinstance(cur, datetime) else time(8, 0)
        c1, c2 = st.columns(2)
        dd = c1.date_input(f"{f['label']}·日期", value=d, key=key + "_d")
        tt = c2.time_input(f"{f['label']}·时间", value=tm, key=key + "_t")
        return datetime.combine(dd, tt)
    return cur


def page_crud(cfg: dict):
    """通用基本信息维护页：列表 + 添加 + 修改 + 删除（带二次确认）。"""
    st.subheader(cfg["title"])
    st.caption(cfg["desc"])

    sql = cfg.get("query",
                  f"SELECT {', '.join(f['name'] for f in cfg['fields'])} "
                  f"FROM {cfg['table']} ORDER BY {cfg['order']}")
    df = query_df(sql)
    show_df(df, empty_text="暂无数据")

    pk = cfg["pk"]
    pk_label = FIELD_LABELS.get(pk, pk)
    tab_add, tab_edit, tab_del = st.tabs(["➕ 添加", "✏️ 修改", "🗑️ 删除"])

    # ---------------- 添加 ----------------
    with tab_add:
        with st.form(f"add_{cfg['table']}", clear_on_submit=True):
            vals = {}
            for f in cfg["fields"]:
                vals[f["name"]] = render_field(f, None, f"add_{cfg['table']}")
            if st.form_submit_button("保存新增", type="primary"):
                if any(v is None or v == "" for v in vals.values()):
                    st.error("所有字段均为必填")
                else:
                    try:
                        insert_row(cfg["table"], vals)
                        flash("success", f"已添加：{vals[pk]}")
                        st.rerun()
                    except pymysql.err.IntegrityError as e:
                        st.error(f"添加失败（编号重复或外键不存在）：{e.args[-1]}")

    # ---------------- 修改 ----------------
    with tab_edit:
        if df.empty:
            st.info("暂无可修改的数据")
        else:
            keys = df[pk].tolist()
            sel = st.selectbox(f"选择要修改的{pk_label}", keys, key=f"edit_sel_{cfg['table']}")
            cur_row = query_one(f"SELECT * FROM {cfg['table']} WHERE {pk} = %s", (sel,))
            with st.form(f"edit_{cfg['table']}"):
                vals = {}
                for f in cfg["fields"]:
                    if f["name"] == pk:
                        st.text_input(f["label"] + "（主键不可修改）", value=sel, disabled=True)
                        vals[f["name"]] = sel
                    else:
                        vals[f["name"]] = render_field(f, cur_row.get(f["name"]), f"edit_{cfg['table']}")
                if st.form_submit_button("保存修改", type="primary"):
                    sets = ", ".join(f"{k} = %s" for k in vals if k != pk)
                    params = [v for k, v in vals.items() if k != pk] + [sel]
                    try:
                        execute(f"UPDATE {cfg['table']} SET {sets} WHERE {pk} = %s", params)
                        flash("success", f"已修改：{sel}")
                        st.rerun()
                    except pymysql.err.IntegrityError as e:
                        st.error(f"修改失败：{e.args[-1]}")

    # ---------------- 删除（二次确认） ----------------
    with tab_del:
        if df.empty:
            st.info("暂无可删除的数据")
        else:
            sel = st.selectbox(f"选择要删除的{pk_label}", df[pk].tolist(),
                               key=f"del_sel_{cfg['table']}")
            st.warning(f"⚠️ 即将删除 {pk_label} = {sel}，该操作不可撤销，"
                       f"若存在关联数据（学生、补考记录等）将无法删除。")
            confirm = st.checkbox("我确认删除该条数据", key=f"del_ok_{cfg['table']}")
            if st.button("确认删除", type="primary", disabled=not confirm,
                         key=f"del_btn_{cfg['table']}"):
                try:
                    execute(f"DELETE FROM {cfg['table']} WHERE {pk} = %s", (sel,))
                    flash("warning", f"已删除：{sel}")
                    st.rerun()
                except pymysql.err.IntegrityError:
                    st.error("删除失败：存在引用该记录的其他数据（外键约束），请先处理关联数据。")


# =====================================================================
# 十五、页面：信息交换（下发 / 合并）
# =====================================================================

def page_exchange(user: dict):
    st.subheader("🔄 信息交换")
    tab1, tab2 = st.tabs(["📤 下发信息（教务处 → 院系）", "📥 合并上报信息（院系 → 教务处）"])

    with tab1:
        st.caption("教务处把汇总后的补考名单按院系下发，院系据此组织学生补考。")
        depts = [d for d in _base_tables()["depts"] if d["YXBH"] != "00"]
        if not depts:
            st.info("暂无院系数据")
        else:
            opts = {f"{d['YXBH']} {d['YXMC']}": d["YXBH"] for d in depts}
            who = st.selectbox("选择下发院系", list(opts.keys()), key="ex_dept")
            yxbh = opts[who]
            df = query_df(
                "SELECT s.XH, s.XM, b.BJMC, b.KCMC, b.KSBZ, b.BKBZ, "
                "       t.KSSJ, cl.JSBH "
                "FROM bk_stud b "
                "JOIN student s ON s.XH = b.XH "
                "JOIN class_info ci ON ci.BJMC = b.BJMC "
                "LEFT JOIN bk_clas cl ON cl.BJMC = b.BJMC AND cl.KCMC = b.KCMC "
                "LEFT JOIN bk_times t ON t.CC = cl.CC "
                "WHERE ci.YXBH = %s ORDER BY b.BJMC, b.KCMC, s.XH", (yxbh,))
            if df.empty:
                st.info("该院系暂无补考名单")
            else:
                st.success(f"{who} 共 {len(df)} 条补考名单，"
                           f"涉及 {df['KCMC'].nunique()} 门课程、{df['BJMC'].nunique()} 个班级")
                show_df(df)
                st.download_button(
                    f"⬇️ 生成下发数据（{who}）", csv_bytes(df),
                    file_name=f"补考名单_下发_{who}.csv", mime="text/csv")

    with tab2:
        st.caption("院系把补考成绩上报教务处，教务处合并入库。"
                   "文件列名：学号、课程名称、补考成绩、补考原因、补考备注（后两列可空）。")
        tpl = pd.DataFrame([{"学号": "2002061001", "课程名称": "管理信息系统",
                             "补考成绩": 78, "补考原因": "00", "补考备注": "10"}])
        st.download_button("⬇️ 下载上报模板", csv_bytes(tpl),
                           file_name="补考成绩上报模板.csv", mime="text/csv")
        up = st.file_uploader("选择上报文件（CSV）", type=["csv"], key="ex_up")
        if not up:
            return
        try:
            src = pd.read_csv(up, dtype=str, encoding="utf-8-sig")
        except Exception as e:
            st.error(f"文件读取失败：{e}")
            return
        need = {"学号", "课程名称"}
        if not need.issubset(set(src.columns)):
            st.error(f"缺少必要列：{'、'.join(need - set(src.columns))}")
            return

        st.markdown(f"**待合并 {len(src)} 行数据**")
        st.dataframe(src.head(20), **WIDE, hide_index=True)
        if len(src) > 20:
            st.caption(f"仅预览前 20 行，实际共 {len(src)} 行")

        if st.button("🔀 数据合并", type="primary"):
            reason_codes = {r["BZBH"] for r in query("SELECT BZBH FROM exam_flag")}
            remark_codes = {r["BZBH"] for r in query("SELECT BZBH FROM bk_flag")}
            ok, bad = 0, []
            for i, row in src.iterrows():
                xh = (row.get("学号") or "").strip()
                kcmc = (row.get("课程名称") or "").strip()
                if not xh or not kcmc:
                    bad.append(f"第 {i + 2} 行：学号或课程名称为空")
                    continue
                stu = query_one("SELECT BJMC FROM student WHERE XH = %s", (xh,))
                if not stu:
                    bad.append(f"第 {i + 2} 行：学号 {xh} 不存在")
                    continue
                if not query_one("SELECT 1 AS X FROM course WHERE KCMC = %s", (kcmc,)):
                    bad.append(f"第 {i + 2} 行：课程《{kcmc}》不存在")
                    continue
                score = to_none(row.get("补考成绩"))
                try:
                    score = int(float(score)) if score is not None else None
                except (TypeError, ValueError):
                    bad.append(f"第 {i + 2} 行：补考成绩不是数字")
                    continue
                if score is not None and not (0 <= score <= 100):
                    bad.append(f"第 {i + 2} 行：补考成绩超出 0~100")
                    continue
                ksbz = (row.get("补考原因") or "00").strip() or "00"
                bkbz = (row.get("补考备注") or "10").strip() or "10"
                if ksbz not in reason_codes:
                    bad.append(f"第 {i + 2} 行：补考原因代码 {ksbz} 无效")
                    continue
                if bkbz not in remark_codes:
                    bad.append(f"第 {i + 2} 行：补考备注代码 {bkbz} 无效")
                    continue
                execute(
                    "INSERT INTO bk_stud (XH, KCMC, BJMC, BKCJ, KSBZ, BKBZ) "
                    "VALUES (%s, %s, %s, %s, %s, %s) "
                    "ON DUPLICATE KEY UPDATE BKCJ = VALUES(BKCJ), "
                    "KSBZ = VALUES(KSBZ), BKBZ = VALUES(BKBZ), BJMC = VALUES(BJMC)",
                    (xh, kcmc, stu["BJMC"], score, ksbz, bkbz))
                ok += 1
            refresh_counts()
            if ok:
                st.success(f"合并完成，成功 {ok} 行")
            if bad:
                st.error(f"以下 {len(bad)} 行未合并：\n\n" + "\n\n".join(bad[:30]))


# =====================================================================
# 十六、页面：数据备份 / 恢复
# =====================================================================

def page_backup(user: dict):
    st.subheader("💾 数据备份 / 恢复")
    tab1, tab2 = st.tabs(["📦 备份", "♻️ 恢复"])

    with tab1:
        st.caption("将 13 张表的全部数据导出为一个 JSON 备份文件，可在需要时原样恢复。")
        if st.button("🗄️ 生成备份文件", type="primary"):
            data = {}
            for t in ALL_TABLES:
                data[t] = query(f"SELECT * FROM {t}")
            payload = json.dumps(
                {"db": "bkxt", "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                 "tables": data},
                ensure_ascii=False, default=str, indent=1)
            st.session_state["_backup"] = payload
            st.success("备份生成成功，请点击下方按钮下载保存。")

        if st.session_state.get("_backup"):
            st.download_button(
                "⬇️ 下载备份文件",
                st.session_state["_backup"].encode("utf-8"),
                file_name=f"bkxt_backup_{datetime.now():%Y%m%d_%H%M%S}.json",
                mime="application/json")

        st.divider()
        st.markdown("**当前各表记录数**")
        # 13 张表的行数合并成一条 SQL：公网每次往返约 0.5 秒，逐表查要 6 秒以上
        union = " UNION ALL ".join(
            f"SELECT '{t}' AS T, COUNT(*) AS C FROM {t}" for t in ALL_TABLES)
        counts = {r["T"]: r["C"] for r in query(union)}
        rows = [{"数据表": t, "中文名称": TABLE_LABELS.get(t, t),
                 "记录数": counts.get(t, 0)} for t in ALL_TABLES]
        st.dataframe(pd.DataFrame(rows), **WIDE, hide_index=True)

    with tab2:
        st.caption("从备份文件恢复数据。恢复会先清空现有 13 张表的数据再导入，请谨慎操作。")
        up = st.file_uploader("选择备份文件（JSON）", type=["json"], key="bk_up")
        if not up:
            return
        try:
            payload = json.loads(up.read().decode("utf-8"))
            tables = payload["tables"]
        except Exception as e:
            st.error(f"备份文件解析失败：{e}")
            return

        info = pd.DataFrame([{"表名": k, "记录数": len(v)} for k, v in tables.items()
                             if k in ALL_TABLES])
        st.dataframe(info, **WIDE, hide_index=True)
        st.warning("⚠️ 恢复操作会清空数据库现有数据并替换为备份内容，且不可撤销。")
        confirm = st.checkbox("我确认执行恢复，原数据将被覆盖", key="bk_ok")
        if st.button("♻️ 开始恢复", type="primary", disabled=not confirm):
            conn = pymysql.connect(**{k: v for k, v in DB_CONFIG.items() if k != "cursorclass"})
            try:
                with conn.cursor() as cur:
                    cur.execute("SET FOREIGN_KEY_CHECKS = 0")
                    for t in ALL_TABLES:
                        cur.execute(f"DELETE FROM {t}")
                    total = 0
                    for t in ALL_TABLES:
                        rows = tables.get(t, [])
                        if not rows:
                            continue
                        cols = list(rows[0].keys())
                        sql = (f"INSERT INTO {t} ({', '.join(cols)}) "
                               f"VALUES ({', '.join(['%s'] * len(cols))})")
                        cur.executemany(sql, [tuple(r.get(c) for c in cols) for r in rows])
                        total += len(rows)
                    cur.execute("SET FOREIGN_KEY_CHECKS = 1")
                conn.commit()
                _base_tables.clear()          # 恢复后基础表已变，缓存必须失效
                st.success(f"恢复完成，共导入 {total} 条记录")
            except Exception as e:
                conn.rollback()
                st.error(f"恢复失败，已回滚：{e}")
            finally:
                conn.close()


# =====================================================================
# 十七、主程序
# =====================================================================

@st.cache_data(ttl=60, show_spinner=False)
def _db_alive() -> bool:
    """连通性检查结果缓存 60 秒，避免每次 rerun 都白跑一次查询（公网约 0.5 秒）。"""
    query_one("SELECT 1 AS OK")
    return True


def main():
    # 数据库连通性检查（失败时给出明确指引，而不是抛异常）
    try:
        _db_alive()
    except pymysql.err.OperationalError as e:
        st.error("无法连接数据库，请检查：\n"
                 "1. 网络能否访问 TiDB Cloud 网关（需外网）；\n"
                 "2. app.py 顶部 DB_CONFIG 的主机、端口、用户名、密码；\n"
                 "3. 是否已在 TiDB Cloud 上执行 `sql/makeup_exam.sql` 建库建表。")
        st.code(str(e))
        st.stop()

    user = st.session_state.get("user")
    if not user:
        render_login()
        return

    page = render_sidebar(user)
    show_flash()

    if page == "🏠 首页 / 用户信息":
        page_home(user)
    elif page == "📥 补考名单录入":
        page_entry_students(user)
    elif page == "🕐 安排补考场次":
        page_arrange_session(user)
    elif page == "🏫 安排补考教室":
        page_arrange_room(user)
    elif page == "✍️ 补考成绩录入":
        page_entry_scores(user)
    elif page == "🔍 补考安排查询":
        page_query_arrange(user)
    elif page == "📊 场次统计表":
        page_session_stat(user)
    elif page == "📄 补考成绩报告单":
        page_score_report(user)
    elif page == "🧾 补考成绩通知单":
        page_score_notice(user)
    elif page == "🔄 信息交换（下发 / 合并）":
        page_exchange(user)
    elif page == "💾 数据备份 / 恢复":
        page_backup(user)
    else:
        # 其余为基本信息维护，统一走通用 CRUD
        # 菜单标签形如“🏛️ 院系信息维护”，去掉前面的图标再匹配，避免图标字符不一致导致找不到页面
        cfg = CRUD_BY_NAME.get(_menu_key(page))
        if cfg:
            page_crud(cfg)
        else:
            st.warning("功能页面不存在")


if __name__ == "__main__":
    main()

"""
雀魂大会室管理插件 (AstrBot, 纯 Python REST 版)
================================================
通过纯 Python 调用雀魂大会室 REST API（contest-gate-202411.maj-soul.com），
实现群内管理雀魂赛事功能。无需 Node.js / mjsoul / WebSocket。

架构:
    QQ群 → AstrBot 插件 (main.py + mjsoul_client.py) → REST API

指令 (以 % 前缀):
    %绑定 赛事id   绑定赛事（自动获取 unique_id）
    %解绑          解绑
    %规则          查看赛事信息
    %名单          查看参赛名单
    %公告          查看公告
    %大厅          查看对局中（选手/实时分数）与准备中
    %待机          查看准备中玩家
    %排名 [条数]   按比赛场规则查看当前排名（昵称/总分/对局数）
    %对局记录 [条数] / %记录  查看最近对局结果
    %添加 id1,id2  添加选手
    %删除 id1,id2  删除选手
    %开赛 [...]    开赛（支持ID/昵称、标签、固定座位、指定点数）
    %暂停 [uuid] / %恢复 [uuid] / %终止 [uuid]  对局控制
    %播报 [开/关]  开/关本群对局播报（每个群独立）
    %帮助          帮助
    %查看配置 / %配置 / %重置配置  管理雀魂账号

对局播报（默认开启，绑定后自动推送）:
    %播报 [开/关]  开/关本群对局播报（每个群独立，不影响其它群）
    对局开始: 名字1,名字2,电脑,电脑
    对局结束: /?paipu=游戏编号
             H:mm:ss - H:mm:ss
             名字 点数
"""
import asyncio
import json
import os
import threading
import time
from pathlib import Path

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.star import Context, Star, register
from astrbot.core.message.components import Plain

from .mjsoul_client import ApiError, MjsoulClient

PLUGIN_NAME = "astrbot_plugin_mjdhs"
# 插件源码目录：仅用于读取/迁移旧版遗留数据，新版不再向这里写入任何持久化文件
PLUGIN_DIR = Path(__file__).resolve().parent


def _plugin_data_dir() -> Path:
    """插件数据目录 data/plugin_data/<plugin_name>/，由 AstrBot 统一管理、备份与迁移。"""
    try:
        from astrbot.api.star import StarTools
        path = StarTools.get_data_dir(PLUGIN_NAME)
        if path:
            return Path(path)
    except Exception as e:
        logger.debug(f"[mjdhs] StarTools.get_data_dir 不可用，按默认规则推算: {e}")
    root = os.environ.get("ASTRBOT_ROOT") or os.getcwd()
    path = Path(root) / "data" / "plugin_data" / PLUGIN_NAME
    path.mkdir(parents=True, exist_ok=True)
    return path


DATA_DIR = _plugin_data_dir()
CONFIG_FILE = DATA_DIR / "mjsoul_config.json"  # 雀魂账号配置（回退文件；优先用插件配置页）
DB_FILE = DATA_DIR / "db.json"  # QQ群 ↔ 赛事绑定
BCAST_FILE = DATA_DIR / "bcast_state.json"  # 播报状态(进行中对局/已播报牌谱)，防重启重复播报

# 已播报牌谱的保留条数：必须远大于每轮拉取的牌谱窗口(limit=20)。
# 旧实现把 ended 用 set 打乱后截到 50 条，历史一多就会把"最近 20 条"里的
# uuid 随机挤出状态表，下一轮被当成新对局再次播报，形成无限重复。
BCAST_ENDED_KEEP = 200
# 播报状态结构版本。旧状态(乱序 ended)在升级后重建基线，立即止血。
BCAST_STATE_VERSION = 2

# 大会室后台的排名规则 rank_rule 枚举（来自官方前端）：
# 12~15 / 206~210 = 最佳连续 N 战精算点，1/2/102~110 = 最近 N 战精算点，
# 0/301 = 累计总分。排名分数由服务端按该规则算好，插件不自己推算公式。
RANK_RULE_SERIES = {12: 2, 13: 3, 14: 4, 15: 5,
                     206: 6, 207: 7, 208: 8, 209: 9, 210: 10}
RANK_RULE_RECENT = {1: 3, 2: 5, 102: 2, 104: 4, 106: 6,
                    107: 7, 108: 8, 109: 9, 110: 10}

# 旧版写在插件自身目录的遗留文件，仅用于一次性迁移
LEGACY_FILES = (
    (PLUGIN_DIR / "mjsoul_config.json", CONFIG_FILE),
    (PLUGIN_DIR / "db.json", DB_FILE),
    (PLUGIN_DIR / "bcast_state.json", BCAST_FILE),
)


def _write_json(path: Path, data) -> None:
    """写入持久化 JSON（临时文件 + 原子替换，避免中断写坏文件）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    try:
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def _migrate_legacy_files() -> None:
    """把旧版写在插件目录的数据搬到 plugin_data；旧文件改名留档，不删除用户数据。"""
    for legacy, new in LEGACY_FILES:
        if not legacy.exists() or new.exists():
            continue
        try:
            new.parent.mkdir(parents=True, exist_ok=True)
            new.write_bytes(legacy.read_bytes())
            try:
                legacy.replace(legacy.with_name(legacy.name + ".migrated"))
            except Exception:
                pass  # 改名失败不影响迁移结果，旧文件保留即可
            logger.info(f"[mjdhs] 已迁移 {legacy.name} → {new}")
        except Exception as e:
            logger.warning(f"[mjdhs] 迁移 {legacy.name} 失败（旧文件保留）: {e}")

# 默认配置仅为占位；真实凭据请在「插件配置页」填写，或通过 %配置 指令修改。
# 配置优先从 AstrBot 插件配置页(_conf_schema.json)读取；首次升级时会自动从旧的
# mjsoul_config.json 迁移账号/密码/白名单（该文件仍向后兼容）。
DEFAULT_CONFIG = {
    "account": "",
    "password": "",
    # 可修改本插件的管理员白名单。
    #   aiocqhttp(OneBot/Go-CQ) 填 QQ 号；qq_official / qq_official_webhook 只能填 openid（拿不到QQ号）。
    # 空列表表示"不单独限制"，此时回到原有逻辑（QQ群主/群管理 / AstrBot全局 admins_id）。
    "admin_ids": [],
    # "any"   = 有任一人即算管理员（群管理 或 AstrBot admins_id 或 上面白名单）
    # "strict" = 只认 admin_ids 白名单；空列表则任何人都不算管理员（可先用白名单再改回来）
    "admin_mode": "any",
    # 对局播报开关与轮询间隔（绑定赛事的群自动推送对局开始/结束）
    "broadcast_enabled": True,
    "poll_interval": 10,
}

ALL_CMDS = {"帮助", "绑定", "解绑", "规则", "名单", "公告", "大厅", "待机",
            "排名", "对局记录", "记录", "查看配置", "配置", "重置配置",
            "添加", "删除", "开赛", "暂停", "恢复", "终止", "播报"}


def _log_send_failure(fut, session: str) -> None:
    """消费跨线程播报 future 的异常，避免日志里出现未取回的 Future exception。"""
    if fut.cancelled():
        return
    exc = fut.exception()
    if exc is not None:
        logger.warning(f"[mjdhs] 播报发送异常 {session}: {type(exc).__name__}: {exc}")


def _pick_text(v, lang="zh"):
    """从雀魂接口的多语言字段中提取指定语言文本。
    兼容: str / {"content":...} / [{"lang":"zh","content":...}] / {"zh":...} / None"""
    if not v:
        return ""
    if isinstance(v, str):
        return v.strip()
    if isinstance(v, dict):
        # 形如 {"zh": "...", "ja": "..."} 或 {"content": "..."}
        if lang in v and v[lang]:
            return _pick_text(v[lang])
        for key in ("content", "text", "zh", "zh-CN", "zh_CN", "ja", "en"):
            if v.get(key):
                return _pick_text(v[key])
        return ""
    if isinstance(v, list):
        # 形如 [{"lang":"zh","content":"..."}, {"lang":"ja","content":"..."}]
        for item in v:
            if isinstance(item, dict) and item.get("lang") == lang:
                t = _pick_text(item.get("content") or item.get("text"))
                if t:
                    return t
        for item in v:
            t = _pick_text(item)
            if t:
                return t
    return ""


@register(PLUGIN_NAME, "SR3MP", "雀魂大会室管理", "1.5.8")
class MjdhsPlugin(Star):
    def __init__(self, context: Context, config=None):
        super().__init__(context)
        _migrate_legacy_files()  # 旧版插件目录数据 → data/plugin_data/<plugin_name>/
        self.config = config
        self._client = None
        self._lock = threading.Lock()
        # 是否使用 AstrBot 插件配置页（_conf_schema.json）作为配置来源
        self._config_is_astrbot = isinstance(config, dict)
        self._load_config()
        self._load_db()
        # ---- 对局开始/结束播报（每群独立） ----
        self._uid_cache = {}        # contest_id -> unique_id 缓存，避免每次轮询都拉赛事列表
        self._bcast_state = {}      # str(cid) -> {running:[], ended:[], seeded:bool}
        self._bcast_stop = threading.Event()
        self._bcast_thread = None
        self._bcast_lock = threading.Lock()  # 只保护轮询线程的创建，避免热重载/并发指令起多个线程
        self._main_loop = None
        try:
            self._main_loop = asyncio.get_event_loop()
        except Exception:
            pass
        self._load_bcast()
        self._ensure_bcast()

    # ---------- 配置/数据库 ----------
    def _load_config(self):
        """加载配置：优先用 AstrBot 插件配置页；缺失时回退旧的 mjsoul_config.json。"""
        cfg = self.config
        if not isinstance(cfg, dict):
            # 没有插件配置 schema（或未传入）→ 走旧的 mjsoul_config.json
            cfg = dict(DEFAULT_CONFIG)
            if CONFIG_FILE.exists():
                try:
                    legacy = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
                    if isinstance(legacy, dict):
                        cfg.update(legacy)
                except Exception:
                    pass
            self.account_cfg = cfg
            self._config_is_astrbot = False
        else:
            self._config_is_astrbot = True
            # 一次性迁移：插件配置页账号为空但旧文件有账号时，把旧值搬过来
            if not cfg.get("account") and CONFIG_FILE.exists():
                try:
                    legacy = json.loads(CONFIG_FILE.read_text(encoding="utf-8"))
                    if legacy.get("account"):
                        for k in ("account", "password", "admin_ids", "admin_mode"):
                            if k in legacy:
                                cfg[k] = legacy[k]
                        self._save_config()
                        logger.info("[mjdhs] 已从 mjsoul_config.json 迁移配置到插件配置页")
                except Exception:
                    pass
            self.account_cfg = cfg

        # 归一化（兼容旧配置文件中缺字段/类型不对的情况）
        ids = self.account_cfg.get("admin_ids") or []
        if not isinstance(ids, (list, tuple, set)):
            ids = [ids]
        self.account_cfg["admin_ids"] = [str(x).strip() for x in ids if str(x).strip()]
        if self.account_cfg.get("admin_mode") not in ("any", "strict"):
            self.account_cfg["admin_mode"] = "any"
        if not isinstance(self.account_cfg.get("broadcast_enabled"), bool):
            self.account_cfg["broadcast_enabled"] = DEFAULT_CONFIG["broadcast_enabled"]
        try:
            iv = int(self.account_cfg.get("poll_interval", 10))
        except (TypeError, ValueError):
            iv = 10
        self.account_cfg["poll_interval"] = max(iv, 3)

    def _admin_ids(self) -> list:
        return list(self.account_cfg.get("admin_ids") or [])

    def _save_config(self):
        """保存配置：写入 AstrBot 插件配置页；不可用时回退 mjsoul_config.json。"""
        if self._config_is_astrbot and isinstance(self.config, dict):
            save = getattr(self.config, "save_config", None)
            if callable(save):
                try:
                    save()
                    return
                except Exception as e:
                    logger.warning(f"[mjdhs] 保存插件配置失败，回退到 mjsoul_config.json: {e}")
        _write_json(CONFIG_FILE, self.account_cfg)

    def _load_db(self):
        self.db = {}
        if DB_FILE.exists():
            try:
                data = json.loads(DB_FILE.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    self.db = data
            except Exception:
                self.db = {}
        # 迁移旧格式: db[gid] = cid(int) -> {"cid": cid, "session": ""}
        migrated = False
        for gid, v in list(self.db.items()):
            if isinstance(v, int) or isinstance(v, str):
                try:
                    self.db[gid] = {"cid": int(v), "session": ""}
                    migrated = True
                except (TypeError, ValueError):
                    self.db.pop(gid, None)
        if migrated:
            self._save_db()

    def _save_db(self):
        _write_json(DB_FILE, self.db)

    @staticmethod
    def _entry_cid(ent) -> int:
        try:
            if isinstance(ent, dict):
                return int(ent.get("cid") or 0)
            return int(ent or 0)
        except (TypeError, ValueError):
            return 0

    # ---------- 雀魂客户端 ----------
    def _get_client(self):
        """获取（必要时新建）已登录的雀魂客户端（线程安全）。

        指令处理走 asyncio.to_thread、播报走独立线程，两者可能同时首次取客户端；
        用锁保证只创建/登录一次，避免重复登录与 token 竞争。
        """
        with self._lock:
            if self._client is None:
                client = MjsoulClient(self.account_cfg.get("account", ""),
                                      self.account_cfg.get("password", ""))
                client.login()
                self._client = client
                logger.info("[mjdhs] 雀魂登录成功")
            return self._client

    def _resolve_unique_id(self, contest_id) -> int:
        """把 contest_id 转 unique_id（直接从赛事列表取）"""
        client = self._get_client()
        try:
            contests = client.fetch_contest_list()
            for c in contests:
                if c.get("contest_id") == int(contest_id):
                    return c.get("unique_id") or None
        except Exception:
            pass
        return None

    # ---------- 指令 ----------
    @filter.command("helpmjdhs", alias={"mjdhs帮助", "雀魂帮助"})
    async def cmd_help(self, event: AstrMessageEvent):
        yield event.plain_result(self._get_help())

    def _get_help(self) -> str:
        return """-----大会室指令说明-----
● 查询类指令(%为前缀)
%绑定 赛事id / %解绑
%规则 / %名单 / %公告
%大厅 / %待机 / %排名 [条数]
%对局记录 [条数] (或 %记录)
● 比赛类指令(需管理员权限)
%开赛 / %暂停 / %恢复 / %终止
%添加 / %删除
● 系统类指令
%帮助 / %查看配置 / %配置 账号 xxx 密码 xxx
%配置 管理 123 456(可修改的人, 可用 清空 移除)
%配置 模式 any/strict (strict=只认白名单)
%播报 开 / %播报 关 (不带参数为切换)"""

    @filter.regex(r"^[%％]")
    async def on_message(self, event: AstrMessageEvent):
        message_str = getattr(event, "message_str", "") or ""
        if not message_str:
            return
        message = message_str.strip().replace("％", "%")

        if not message.startswith("%"):
            return
        body = message[1:].strip()

        # 匹配指令（长指令优先）
        cmd = ""
        param = body
        for c in sorted(ALL_CMDS, key=len, reverse=True):
            if body.startswith(c):
                cmd = c
                param = body[len(c):].strip()
                break
        if not cmd:
            return

        # 帮助
        if cmd == "帮助":
            yield event.plain_result(self._get_help())
            return

        gid = event.get_group_id() or event.session_id
        is_admin = self._is_admin(event)

        # 配置类指令（任何群管理员）
        if cmd == "查看配置":
            if not is_admin:
                yield event.plain_result("需要管理员权限")
                return
            yield event.plain_result(self._format_config())
            return
        if cmd == "配置":
            if not is_admin:
                yield event.plain_result("需要管理员权限")
                return
            yield event.plain_result(self._do_config(param))
            return
        if cmd == "重置配置":
            if not is_admin:
                yield event.plain_result("需要管理员权限")
                return
            self.account_cfg = dict(DEFAULT_CONFIG)
            with self._lock:
                self._client = None
            self._save_config()
            yield event.plain_result("配置已重置")
            return

        # 绑定类（需要管理员权限）
        if cmd == "绑定":
            if not is_admin:
                yield event.plain_result("绑定需要管理员权限")
                return
            # 绑定会拉取赛事列表（网络 I/O），放到线程池，避免阻塞 AstrBot 事件循环
            result = await asyncio.to_thread(self._do_bind, gid, param, str(event.session))
            yield event.plain_result(result)
            return
        if cmd == "解绑":
            if not is_admin:
                yield event.plain_result("解绑需要管理员权限")
                return
            self.db.pop(gid, None)
            self._save_db()
            yield event.plain_result("已解绑")
            return

        # 写操作（添加/删除选手、开赛、对局控制）需管理员权限
        if cmd in {"添加", "删除", "开赛", "暂停", "恢复", "终止"} and not is_admin:
            yield event.plain_result("该指令需要管理员权限")
            return

        # 需要绑定的查询类
        ent = self.db.get(gid)
        cid = self._entry_cid(ent)
        if not cid:
            yield event.plain_result("尚未绑定赛事。请先使用 %绑定 赛事id")
            return
        # 自我修复：老绑定记录缺 session 时顺手补录（对局播报需要推送地址）
        if isinstance(ent, dict) and not ent.get("session"):
            ent["session"] = str(event.session)
            self._save_db()

        # 对局播报开关（本群独立）
        if cmd == "播报":
            yield event.plain_result(self._do_bcast_toggle(gid, ent, param))
            return

        # 所有雀魂 REST 请求都在线程池执行：urllib 是同步阻塞的（timeout=20），
        # 若直接在 async 处理器里调用，单条命令最长会卡住整个 AstrBot 消息事件循环
        result = await asyncio.to_thread(self._do_query, cmd, cid, param)
        yield event.plain_result(result)

    def _is_admin(self, event) -> bool:
        mode = self.account_cfg.get("admin_mode", "any")
        admins = self._admin_ids()

        # 1) 配置白名单（最高优先级）。aiocqhttp 填 QQ 号；qq_official/qq_official_webhook 填 openid
        sid = str(event.get_sender_id() or "")
        if sid and sid in admins:
            return True

        if mode == "strict":
            return False  # 严格模式只认白名单

        # 2) OneBot v11 (aiocqhttp)：原始事件里有群角色 sender.role (owner/admin/member)
        if event.get_platform_name() == "aiocqhttp":
            raw = getattr(getattr(event, "message_obj", None), "raw_message", None)
            if isinstance(raw, dict):
                role = (raw.get("sender") or {}).get("role", "")
                if role in ("owner", "admin"):
                    return True
        # 3) 兜底：AstrBot 全局配置 admins_id。qq_official 事件里没有群角色，只能靠它/白名单
        return event.is_admin()

    # ---------- 业务 ----------
    def _do_bind(self, gid: str, param: str, session_str: str = "") -> str:
        if not param.isdigit():
            return "请输入正确的赛事id（数字）"
        cid = int(param)
        try:
            client = self._get_client()
            contests = client.fetch_contest_list()
            for c in contests:
                if c.get("contest_id") == cid:
                    self.db[gid] = {"cid": cid, "session": session_str}
                    self._save_db()
                    self._uid_cache[cid] = c.get("unique_id")
                    self._ensure_bcast()
                    return f"{cid}绑定成功。"
            return f"未找到赛事 {cid}（请确认该账号有管理权限）"
        except ApiError as e:
            return f"绑定失败: {e}"
        except Exception as e:
            return f"绑定异常: {e}"

    def _do_bcast_toggle(self, gid: str, ent, param: str = "") -> str:
        """%播报 [开/关]：显式设置或切换本群对局播报（每个群独立，不影响其它群）。"""
        text = (param or "").strip().lower()
        if text in ("开", "开启", "on", "enable", "1"):
            want = True
        elif text in ("关", "关闭", "off", "disable", "0"):
            want = False
        elif text:
            return "用法: %播报 开 / %播报 关 / %播报 (不带参数为切换)"
        else:
            want = None  # 不带参数才切换

        if not isinstance(ent, dict):
            # 老格式 db[gid]=int(cid)：默认开启，统一升级为带开关的字典
            ent = {"cid": self._entry_cid(ent), "session": ""}
            self.db[gid] = ent
        cur = ent.get("broadcast", True)
        ent["broadcast"] = (not cur) if want is None else want
        self._save_db()
        if ent["broadcast"]:
            self._ensure_bcast()  # 确保轮询线程在跑（全局开关开启时）
            return "播报已开启"
        return "播报已关闭"

    def _do_query(self, cmd: str, cid: int, param: str = "") -> str:
        try:
            client = self._get_client()
            uid = self._resolve_unique_id(cid)
            if not uid:
                return f"无法解析赛事 {cid} 的 unique_id"
            season = self._get_active_season(client, uid)

            if cmd == "名单":
                players = client.fetch_season_player_list(uid, season)
                res = f"[参赛名单({len(players)}人)]\n"
                res += ",".join(p.get("nickname", "?") for p in players)
                return res
            if cmd == "公告":
                notices = client.fetch_announcement(uid)
                res = "[公告]\n"
                if not notices:
                    res += "(无)"
                else:
                    for n in notices:
                        if isinstance(n, dict):
                            title = _pick_text(n.get("title"))
                            body = _pick_text(n.get("content")) or _pick_text(n.get("content_list"))
                            res += ((title + "\n") if title else "") + (body or "") + "\n"
                        else:
                            res += str(n) + "\n"
                return res
            if cmd == "大厅":
                ready = client.fetch_ready_player_list(uid, season)
                running = client.fetch_running_game_list(uid, season)
                res = f"[对局中({len(running)}局)]\n"
                if not running:
                    res += "(无)"
                else:
                    res += "\n".join(
                        self._format_running_game(g, rt)
                        for g, rt in zip(running, self._fetch_realtime_batch(client, running))
                    )
                res += f"\n[准备中({len(ready)}人)]\n"
                res += "(无)" if not ready else ",".join(p.get("nickname", "?") for p in ready)
                return res
            if cmd == "待机":
                ready = client.fetch_ready_player_list(uid, season)
                res = f"[准备中({len(ready)}人)]\n"
                res += "(无)" if not ready else ",".join(p.get("nickname", "?") for p in ready)
                return res
            if cmd == "排名":
                return self._format_rank(client, uid, season, param)
            if cmd in ("对局记录", "记录"):
                return self._format_game_records(client, uid, season, param)
            if cmd == "规则":
                return self._format_rules(cid)
            if cmd == "添加":
                if not param:
                    return "请加上选手ID, 半角逗号分隔\n例: %添加 144687,13286280"
                return self._do_add(client, uid, season, param)
            if cmd == "删除":
                if not param:
                    return "请加上选手ID, 半角逗号分隔\n例: %删除 144687"
                return self._do_remove(client, uid, season, param)
            if cmd == "开赛":
                return self._do_start(client, uid, season, param)
            if cmd in ("暂停", "恢复", "终止"):
                return self._do_game_control(client, uid, cmd, param)
            return "暂未支持该指令"
        except ApiError as e:
            return f"查询失败: {e}"
        except Exception as e:
            return f"异常: {e}"

    # ---------- 大厅/排名/对局记录 ----------
    @staticmethod
    def _parse_limit(param, default: int, cap: int) -> int:
        """从指令参数里取条数，非法值回退默认值。"""
        try:
            n = int(str(param).strip())
        except (TypeError, ValueError):
            n = default
        return max(1, min(n, cap))

    @staticmethod
    def _fetch_realtime_batch(client, games) -> list:
        """并发拉取各局实时分数，避免多局时串行等待拖慢 %大厅。"""
        fetch = getattr(client, "fetch_game_realtime", None)
        if not callable(fetch) or not games:
            return [{} for _ in games]

        def one(g):
            uuid = g.get("game_uuid") if isinstance(g, dict) else None
            return fetch(uuid) if uuid else {}

        from concurrent.futures import ThreadPoolExecutor
        try:
            with ThreadPoolExecutor(max_workers=min(8, len(games))) as pool:
                return list(pool.map(one, games))
        except Exception:
            return [{} for _ in games]

    def _format_running_game(self, game, rt) -> str:
        """单局：选手+实时分数，附场次与对局编号（供暂停/终止使用）。"""
        game = game if isinstance(game, dict) else {}
        rt = rt if isinstance(rt, dict) else {}
        players = game.get("players") or []
        scores = rt.get("scores") or []
        seats = []
        for i, p in enumerate(players):
            if not isinstance(p, dict):
                continue
            nick = (p.get("nickname") or "?") if p.get("account_id") else "电脑"
            sc = scores[i] if i < len(scores) else None
            seats.append(f"{nick} {sc if sc is not None else '--'}")
        line1 = " / ".join(seats) if seats else "(无选手信息)"

        stage = ""
        try:
            terms = ("东", "南", "西", "北")
            ch, ju, ben = int(rt.get("chang", 0)), int(rt.get("ju", 0)) + 1, int(rt.get("ben", 0))
            if 0 <= ch < len(terms):
                stage = f"{terms[ch]}{ju}局 {ben}本"
        except (TypeError, ValueError):
            pass
        line2 = " | ".join(x for x in (stage, game.get("game_uuid") or "?") if x)
        return line1 + "\n  " + line2

    def _format_rank(self, client, uid, season, param: str = "") -> str:
        """%排名：当前排名（昵称 / 总分 / 对局数），名次按官方榜单得点排序。"""
        # 默认列出全部选手（最多 50 人），与原版 mjdhs 一致
        limit = self._parse_limit(param, 50, 50)
        rank_list, total = [], 0
        try:
            # 官方榜单以得点 score 排序，接口返回顺序不一定等于展示顺序；
            # 分页取全量后在本地重排，避免漏掉得分更高却排在后面的选手。
            page = 100
            for offset in range(0, 1000, page):
                data = client.fetch_season_player_rank(
                    uid, season, offset=offset, limit=page)
                if isinstance(data, dict):
                    batch = data.get("rank") or []
                    total = int(data.get("total") or len(batch) or 0)
                elif isinstance(data, list):
                    batch, total = data, len(data)
                else:
                    batch = []
                if not isinstance(batch, list):
                    batch = []
                rank_list.extend(batch)
                if len(batch) < page or (total and len(rank_list) >= total):
                    break
        except Exception:
            rank_list = []
        if rank_list:
            rank_list = [it for it in rank_list if isinstance(it, dict)]
            rule_kind, rule_n, rule_name = self._get_rank_rule(client, uid, season)
            # 分数以服务端按比赛场规则算好的得点 score 为准；接口没给 score 时，
            # 按规则从官方成绩序列（最近 N 战 / 最佳连续 N 战）取点，不自行推算公式。
            for it in rank_list:
                if not self._has_score_field(it) and rule_kind and rule_n:
                    s = self._score_by_rule(it, rule_kind, rule_n)
                    if s is not None:
                        it["score"] = s
            # 不同版本接口的对局数字段位置不一致，取不到时从牌谱统计真实局数
            if any(self._rank_games(it) == 0 for it in rank_list):
                games_map = self._games_from_records(client, uid, season)
                for it in rank_list:
                    if self._rank_games(it):
                        continue
                    n = (games_map.get(str(it.get("nickname") or ""))
                         or games_map.get(str(it.get("account_id") or "")))
                    if n:
                        it["game_count"] = n
            rank_list.sort(
                key=lambda it: (-self._rank_score(it), str(it.get("nickname") or "")))
            return self._render_rank(rank_list[:limit], total or len(rank_list),
                                      rule_name)
        # 旧赛事无赛季排名时，用牌谱累计出排名，保证 %排名 有正常结果
        try:
            records = client.fetch_game_records(uid, season, limit=100)
        except Exception:
            records = []
        agg = self._aggregate_rank(records)
        return self._render_rank(agg[:limit], len(agg))

    @staticmethod
    def _games_from_records(client, uid, season) -> dict:
        """从牌谱统计每位选手的真实对局数（昵称、account_id 双键）。"""
        games = {}
        page = 100
        try:
            for offset in range(0, 1000, page):
                records = client.fetch_game_records(uid, season, offset=offset, limit=page)
                if not isinstance(records, list) or not records:
                    break
                for rec in records:
                    if not isinstance(rec, dict):
                        continue
                    head = rec.get("head") if isinstance(rec.get("head"), dict) else {}
                    accounts = rec.get("accounts") or head.get("accounts") or []
                    for acc in accounts:
                        if not isinstance(acc, dict):
                            continue
                        for key in (str(acc.get("nickname") or ""),
                                    str(acc.get("account_id") or "")):
                            if key and key != "0":
                                games[key] = games.get(key, 0) + 1
                if len(records) < page:
                    break
        except Exception:
            pass
        return games

    @staticmethod
    def _first_num(item, keys) -> int:
        """兼容不同版本排名接口的字段名。"""
        for k in keys:
            v = item.get(k)
            if isinstance(v, bool):
                continue
            if isinstance(v, (int, float)):
                return int(v)
            if isinstance(v, str) and v.strip().lstrip("-").isdigit():
                return int(v.strip())
        return 0

    @classmethod
    def _get_rank_rule(cls, client, uid, season):
        """读取比赛场后台设定的排名规则，返回 (类型, 局数, 规则名)。"""
        raw = None
        try:
            detail = client.fetch_contest_season_detail(uid, season)
            if isinstance(detail, dict):
                raw = detail.get("rank_rule")
                for key in ("season", "basic", "detail"):
                    sub = detail.get(key)
                    if raw is None and isinstance(sub, dict):
                        raw = sub.get("rank_rule")
        except Exception:
            pass
        if raw is None:
            try:
                for s in client.fetch_contest_season_list(uid) or []:
                    if isinstance(s, dict) and str(s.get("season_id")) == str(season):
                        raw = s.get("rank_rule")
                        break
            except Exception:
                pass
        return cls._parse_rank_rule(raw)

    @staticmethod
    def _parse_rank_rule(raw):
        try:
            r = int(raw)
        except (TypeError, ValueError):
            return ("", 0, "")
        if r in RANK_RULE_SERIES:
            n = RANK_RULE_SERIES[r]
            return ("series", n, f"最佳连续{n}战精算点")
        if r in RANK_RULE_RECENT:
            n = RANK_RULE_RECENT[r]
            return ("recent", n, f"最近{n}战精算点")
        return ("total", 0, "累计总分")

    @staticmethod
    def _has_score_field(item) -> bool:
        """服务端是否已给出按比赛场规则算好的得点。"""
        for k in ("score", "display_score"):
            v = item.get(k)
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                return True
            if isinstance(v, str) and v.strip():
                return True
        return False

    @classmethod
    def _score_by_rule(cls, item, kind, n):
        """接口没给 score 时，按规则从官方成绩序列取点。"""
        data = item.get("data") if isinstance(item.get("data"), dict) else {}
        games = None
        if kind == "series":
            hsp = (data.get("highest_series_points")
                   or item.get("highest_series_points") or [])
            if isinstance(hsp, list):
                for e in hsp:
                    if isinstance(e, dict) and cls._first_num(e, ("key",)) == n:
                        games = e.get("results")
                        break
        elif kind == "recent":
            rg = data.get("recent_games") or item.get("recent_games") or []
            if isinstance(rg, list):
                games = rg[:n]
        if isinstance(games, list) and games:
            vals = [cls._first_num(g, ("total_point", "score", "point"))
                    for g in games if isinstance(g, dict)]
            return float(sum(vals))
        return None

    @classmethod
    def _rank_score(cls, item) -> float:
        """官方榜单的排名依据：得点 score（已含顺位得点、人工修正分）。

        score 缺失时回退到累计打点 total_point/accumulate_point，兼容老版本接口
        与牌谱聚合降级的条目。
        """
        for k in ("score", "display_score"):
            v = item.get(k)
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                return float(v)
            if isinstance(v, str):
                try:
                    return float(v.strip())
                except ValueError:
                    pass
        return float(cls._first_num(item, ("total_point", "accumulate_point",
                                            "total_score")))

    @classmethod
    def _rank_games(cls, item) -> int:
        """对局数：官方接口把它放在 data.total_game_count（嵌套对象）。"""
        data = item.get("data") if isinstance(item.get("data"), dict) else {}
        for src in (data, item):
            for k in ("total_game_count", "game_count", "total_count",
                      "game_count_total", "match_count"):
                n = cls._first_num(src, (k,))
                if n:
                    return n
        # 计算排名接口：对局数 = 一到四位次数之和
        pos = sum(cls._first_num(item, (k,)) for k in
                  ("rank_1_count", "rank_2_count", "rank_3_count", "rank_4_count"))
        if pos:
            return pos
        recent = data.get("recent_games")
        return len(recent) if isinstance(recent, list) else 0

    def _render_rank(self, items, total: int = 0, rule_name: str = "") -> str:
        rows = []
        for i, it in enumerate(items, 1):
            if not isinstance(it, dict):
                continue
            name = it.get("nickname") or "?"
            # 官网「总分」列 = 得点扣除人工修正分后的实际打点
            point = self._rank_score(it) - self._first_num(it, ("modify_score",))
            point_txt = f"{point:g}"
            games = self._rank_games(it)
            rows.append(f"{i}. {name} / {point_txt} / {games}")
        if not rows:
            return "[排名(0人)]\n(无)"
        label = f"{rule_name}, " if rule_name else ""
        if total and total > len(rows):
            head = f"[排名({label}共{total}人, 前{len(rows)}名)]"
        else:
            head = f"[排名({label}{total or len(rows)}人)]"
        return head + "\n姓名 / 总分 / 对局数\n" + "\n".join(rows)

    @staticmethod
    def _aggregate_rank(records) -> list:
        """从牌谱的每位选手最终点数累计总分与对局数。"""
        stat = {}
        for rec in records or []:
            rec = rec if isinstance(rec, dict) else {}
            head = rec.get("head") if isinstance(rec.get("head"), dict) else {}
            accounts = rec.get("accounts") or head.get("accounts") or []
            result = rec.get("result") or head.get("result") or {}
            players = result.get("players") if isinstance(result, dict) else None
            if not players:
                continue
            name_by_seat = {
                a.get("seat"): a.get("nickname") or "电脑"
                for a in accounts if isinstance(a, dict) and a.get("seat") is not None
            }
            for p in players:
                if not isinstance(p, dict):
                    continue
                nick = name_by_seat.get(p.get("seat")) or "电脑"
                try:
                    pt = int(p.get("part_point_1") or 0)
                except (TypeError, ValueError):
                    pt = 0
                s = stat.setdefault(nick, {"nickname": nick, "total_point": 0, "game_count": 0})
                s["total_point"] += pt
                s["game_count"] += 1
        return sorted(stat.values(), key=lambda x: x["total_point"], reverse=True)

    def _format_game_records(self, client, uid, season, param: str = "") -> str:
        """%对局记录：最近若干局结果，格式与对局结束播报一致。"""
        limit = self._parse_limit(param, 5, 20)
        records = client.fetch_game_records(uid, season, limit=max(limit, 10))
        if not records:
            return "[对局记录(0条)]\n(无)"
        picked = records[:limit]
        res = f"[对局记录(最近{len(picked)}条)]"
        for rec in picked:
            res += "\n" + self._format_end(rec)
        if len(records) > len(picked):
            res += f"\n(还有更多记录，可用 %对局记录 {min(len(records), 20)} 查看)"
        return res

    def _get_active_season(self, client, uid) -> int:
        """从显式传入的客户端查询当前赛季，避免隐式依赖 self._client 的初始化时序。"""
        try:
            seasons = client.fetch_contest_season_list(uid)
            if not seasons:
                return 0
            # 优先返回当前进行中的赛季(state==2)，否则取最新创建的赛季
            for s in seasons:
                if isinstance(s, dict) and s.get("state") == 2:
                    return s.get("season_id", 0)
            return seasons[-1].get("season_id", 0) if isinstance(seasons[-1], dict) else 0
        except Exception:
            pass
        return 0

    # ---------- 选手添加/删除 ----------
    def _do_add(self, client, uid: int, season: int, param: str) -> str:
        # 添加选手: %添加 id1,id2
        ids = [x.strip() for x in param.replace("\n", ",").split(",") if x.strip()]
        if not ids:
            return "未识别到选手ID"
        accounts = client.search_accounts(ids)
        found = {str(a.get("account_id")): a.get("nickname", "?") for a in accounts}
        missing = [i for i in ids if i not in found]
        if missing:
            return "以下ID无效或不存在: " + ",".join(missing)
        account_list = [{"account_id": int(i), "nickname": found[i]} for i in ids]
        result = client.add_contest_season_player(uid, season, account_list)
        success = result.get("success", [])
        failed = result.get("failed", [])
        parts = []
        if success:
            names = [found.get(str(s), str(s)) for s in success]
            parts.append("成功添加: " + ",".join(names))
        if failed:
            fnames = [(f.get("account_id"), f.get("error", "")) for f in failed]
            parts.append("失败: " + "; ".join(str(fid) + "(" + str(err) + ")" for fid, err in fnames))
        return "\n".join(parts) if parts else "无结果"
    def _format_rules(self, cid) -> str:
        """把 game_mode.detail_rule 的原始开关翻译成可读规则说明"""
        client = self._get_client()
        cid = int(cid)
        uid = self._resolve_unique_id(cid)
        if not uid:
            return f"无法解析赛事 {cid} 的 unique_id"
        detail = client.fetch_contest_detail(uid)
        nm = _pick_text(detail.get("contest_name")) or "?"
        gm = detail.get("game_mode") or {}
        r = gm.get("detail_rule") or {}

        def val(k, d):
            v = r.get(k, d)
            return str(v) if v not in (None, "") else str(d)

        L = [f"{cid} {nm} — 规则说明"]

        # 基础参数
        L.append("")
        L.append("【基础参数】")
        # 基础参数：字段名取自官网大会室 detail_rule 真实默认对象
        # (init_point=初始点数; fandian=返点; jingsuanyuandian=精算原点;
        #  dora_count=宝牌数量; time_fixed/time_add=每巡思考时间+长考时间;
        #  liqibang_value=立直供托点数; changbang_value=场棒点数;
        #  shiduan=食断; noting_fafu_*=顺位得分; shunweima_*=顺位马)
        L.append(f"・初始点数：{val('init_point','25000')}　返点：{val('fandian','30000')}")
        L.append(f"・精算原点：{val('jingsuanyuandian','25000')}　宝牌数量：{val('dora_count','3')} 枚")
        L.append(f"・时间：{val('time_fixed','5')} 思考 + 每次操作 +{val('time_add','20')}s")
        L.append(f"・立直供托点数：{val('liqibang_value','1000')}　场棒点数："
                 f"{val('changbang_value','300')}")
        L.append(f"・食断：{self._fmt_flag(r.get('shiduan', 1))}　顺位得分："
                 f"{val('noting_fafu_1','1000')}/{val('noting_fafu_2','1500')}/"
                 f"{val('noting_fafu_3','3000')}"
                 f"　顺位马：{val('shunweima_2','5')}/{val('shunweima_3','-5')}/"
                 f"{val('shunweima_4','-15')}")

        # 特殊牌型（have_* 系列）
        have = sorted(k for k in r if k.startswith("have_"))
        on  = [k[5:] for k in have if r.get(k)]
        off = [k[5:] for k in have if not r.get(k)]
        # 中文名对照官方大会室 zh 词典
        # (tou_tiao=头跳; si_gang_san_le_liu_ju=四杠散了流局; nan_ru_xi_ru=南入/西入;
        #  gang_biao_dora=杠表宝牌; gang_li_dora=杠里宝牌; li_dora=里宝牌;
        #  local_yaku=古役; renhe=人和; tianbian=天边)
        NAME = {
            "yifa": "一发", "toutiao": "头跳", "zimosun": "自摸损",
            "qieshangmanguan": "切上满贯", "sifenglianda": "四风连打",
            "sigangsanle": "四杠散了", "sijializhi": "四家立直",
            "sanjiahele": "三家和了", "biad_dora": "表宝牌",
            "biao_dora": "表宝牌", "gang_biao_dora": "杠表宝牌",
            "gang_li_dora": "杠里宝牌", "li_dora": "里宝牌",
            "nanruxiru": "南入/西入", "jiuzhongjiupai": "九种九牌",
            "helelianzhuang": "和了连庄", "tingpailianzhuang": "听牌连庄",
            "helezhongju": "和了终局", "tingpaizhongju": "听牌终局",
            "liujumanguan": "流局满贯",
            # 大会室 detail_rule 可能出现的补充字段（官方名）
            "red_dora": "赤宝牌", "local_yaku": "古役", "renhe": "人和", "tianbian": "天边",
        }
        def cn(k):
            return NAME.get(k, k)
        L.append("")
        L.append("【特殊牌型】")
        if on:
            L.append("允许：" + "、".join(cn(k) for k in on))
        if off:
            L.append("禁止：" + "、".join(cn(k) for k in off))

        # 规则开关
        # 只保留立直麻将的正常规则开关。
        # 对照官方 zh 词典: ji_fei=击飞; renhe=人和; shiti=食替;
        #   nontsumo_liqi=末巡立直(Local Yaku/Last Turn Riichi);
        #   baopai_extend_settings=宝牌相关扩展设置(表/里/杠宝牌开关)。
        # 已剔除的特色玩法开关(官方 game_mode_dora3=宝牌狂热、game_mode_xiuluo=修罗之战、
        #   game_mode_wanxiang=万象修罗、game_mode_chiyu=赤羽之战 等的组成字段，不属于正常模式):
        #   dora3_mode / guyi_mode / tianming_mode / jiuchao_mode / muyu_mode /
        #   yongchang_mode / huansanzhang / open_hand / reveal_discard
        SW = [
            ("can_jifei",        "击飞",     "允许击飞", "禁止击飞"),
            ("enable_renhe",     "人和",     "允许人和", "禁止人和"),
            ("enable_shiti",     "食替",     "允许食替", "禁止食替"),
            ("enable_nontsumo_liqi","末巡立直","开启",    "关闭"),
            ("enable_baopai_extend_settings","宝牌扩展","开启", "关闭"),
            ("ming_dora_immediately_open","宝牌即开","开启", "关闭"),
        ]
        L.append("")
        L.append("【规则开关】")
        for k, label, ya, yb in SW:
            if k in r:
                L.append(f"・{label}：{ya if r.get(k) else yb}")

        # 禁用功能（disable_* 系列：开启即禁用该功能）
        DIS = [
            ("disable_angang_guoshi",   "暗杠"),
            ("disable_composite_yakuman", "复合役满"),
            ("disable_double_wind_four_fu", "双风四符"),
            ("disable_double_yakuman",  "双役满"),
            ("disable_leijiyiman",      "连击役满"),
            ("disable_multi_yukaman",   "多重役满"),
            ("disable_broadcast",       "广播"),
            ("disable_chat_room",       "聊天室"),
        ]
        blocked = [label for k, label in DIS if r.get(k)]
        L.append("")
        L.append("【禁用功能】" + ("、".join(blocked) if blocked else "无（全部允许）"))
        return "\n".join(L)

    @staticmethod
    def _fmt_flag(v) -> str:
        """detail_rule 开关值 → 开启/关闭（兼容 1/0、True/False）"""
        try:
            return "开启" if int(v) else "关闭"
        except (TypeError, ValueError):
            return "开启" if v else "关闭"


    def _do_remove(self, client, uid: int, season: int, param: str) -> str:
        # 删除选手: %删除 id1,id2
        ids = [x.strip() for x in param.replace("\n", ",").split(",") if x.strip()]
        if not ids:
            return "未识别到选手ID"
        players = client.fetch_season_player_list(uid, season)
        in_list = {str(p.get("account_id")): p.get("nickname", "?") for p in players}
        not_in = [i for i in ids if i not in in_list]
        if len(ids) == 1 and not_in:
            return "ID " + ids[0] + " 不在名单中"
        account_list = [{"account_id": int(i), "nickname": in_list.get(i, "?")} for i in ids if i in in_list]
        if not account_list:
            return "所有ID都不在名单中"
        result = client.remove_contest_season_player(uid, season, account_list)
        success = result.get("success", [])
        failed = result.get("failed", [])
        parts = []
        if success:
            names = [in_list.get(str(s), str(s)) for s in success]
            parts.append("已删除: " + ",".join(names))
        if failed:
            fnames = [(f.get("account_id"), f.get("error", "")) for f in failed]
            parts.append("失败: " + "; ".join(str(fid) + "(" + str(err) + ")" for fid, err in fnames))
        return "\n".join(parts) if parts else "无结果"

    def _do_start(self, client, uid: int, season: int, param: str) -> str:
        # 开赛语法:
        #   %开赛                                          → 自动用准备中玩家开赛
        #   %开赛 1234567,13579248                         → 指定玩家ID（不足4人补AI）
        #   %开赛 玩家1,玩家2,...                          → 指定玩家昵称（不足4人补AI）
        #   %开赛 玩家列表||标签                            → 设置对局标签(remark)
        #   %开赛 !玩家列表                                → 固定座位（不随机交换）
        #   %开赛 玩家1 500,玩家2 500,500,500              → 指定初始点数
        try:
            raw = param.strip()

            # 1. 解析标签: ||xxx
            remark = ""
            if "||" in raw:
                body, remark = raw.split("||", 1)
                raw = body.strip()

            # 2. 解析固定座位: !前缀
            shuffle_seats = True
            if raw.startswith("!"):
                shuffle_seats = False
                raw = raw[1:].strip()

            # 3. 如果完全为空，自动取准备中玩家（不足4人自动补AI）
            if not raw:
                ready = client.fetch_ready_player_list(uid, season)
                if not ready:
                    return "没有准备中的玩家，请指定玩家（%开赛 玩家列表）或让更多人进房准备"
                account_list = [p.get("account_id") for p in ready]
                names = [p.get("nickname", "?") for p in ready]
                init_points = [25000] * len(account_list)

            else:
                parts = [x.strip() for x in raw.replace("\n", ",").split(",") if x.strip()]
                account_list = []
                names = []
                init_points = []
                nickname_search_parts = []

                for part in parts:
                    # "玩家1 500" 形式（昵称+点数）
                    if " " in part:
                        sub = part.split()
                        if len(sub) >= 2:
                            try:
                                pt = int(sub[-1])
                                nickname_search_parts.append(sub[0])
                                init_points.append(pt)
                                continue
                            except ValueError:
                                pass
                    nickname_search_parts.append(part)

                # 全纯数字 = ID模式
                all_numeric = all(p.isdigit() for p in nickname_search_parts)

                if all_numeric:
                    ids = list(nickname_search_parts)
                    accounts = client.search_accounts(ids)
                    found = {str(a.get("account_id")): a.get("nickname", "?") for a in accounts}
                    missing = [i for i in ids if i not in found]
                    if missing:
                        return "以下ID无效或不存在: " + ",".join(missing)
                    account_list = [int(i) for i in ids]
                    names = [found.get(i, i) for i in ids]
                else:
                    for nm in nickname_search_parts:
                        search_results = client.fetch_season_player_list(uid, season, search=nm)
                        found_id = None
                        found_name = None
                        for sr in search_results:
                            if sr.get("nickname", "").strip().lower() == nm.strip().lower():
                                found_id = sr.get("account_id")
                                found_name = sr.get("nickname", nm)
                                break
                        if not found_id and search_results:
                            found_id = search_results[0].get("account_id")
                            found_name = search_results[0].get("nickname", nm)
                        if not found_id:
                            return f"未找到玩家: {nm}"
                        account_list.append(found_id)
                        names.append(found_name)

                # 补齐点数（默认25000）
                if init_points:
                    while len(init_points) < len(account_list):
                        init_points.append(25000)
                    init_points = init_points[:len(account_list)]
                else:
                    init_points = [25000] * len(account_list)

            # 查询赛事规则：目标人数（四麻4人/三麻3人）与规则初始点数
            target = 4
            default_point = 25000
            try:
                detail = client.fetch_contest_detail(uid)
                gm = (detail or {}).get("game_mode") or {}
                if gm.get("mode") in (11, 12):      # EAST_3 / SOUTH_3 → 三麻
                    target = 3
                ip = (gm.get("detail_rule") or {}).get("init_point")
                if ip:
                    default_point = int(ip)
            except Exception:
                pass

            if len(account_list) > target:
                return f"玩家数量({len(account_list)})超过{target}人上限，请检查名单"
            if len(set(account_list)) != len(account_list):
                return "玩家列表中存在重复，请检查名单"

            ai_level = 0  # 0=摸切电脑（与 mjdhs 一致）; 服务器会把占位 0 填充为摸切AI
            msg_suffix = ""
            ai_count = target - len(account_list)
            if ai_count > 0:
                # 用 account_id=0 占位补 AI（官方前端 create_game_plan 同款做法）
                for _ in range(ai_count):
                    account_list.append(0)
                    names.append("电脑")
                    init_points.append(default_point)
                msg_suffix = f"（真人{target-ai_count}人，自动补电脑×{ai_count}）"

            # AI 位点数=规则初点，校验总点数守恒（官方前端同样强制）
            if sum(init_points) != default_point * target:
                return (f"初始点数总和({sum(init_points)})与规则不符，"
                        f"应等于 {default_point}×{target}，请重新指定")

            wanted = {int(a) for a in account_list if a}

            # 关键：先查这些人是不是已经在对局里（跨赛季查，避免只查当前赛季漏判）
            # 雀魂对"玩家已在局中"的开赛请求会返回成功但根本不开新局，必须拦在这里
            def _all_running():
                games = {}
                for s in (0, season):
                    try:
                        for g in (client.fetch_running_game_list(uid, s) or []):
                            if g.get("game_uuid"):
                                games[g["game_uuid"]] = g
                    except Exception:
                        pass
                return list(games.values())

            before = _all_running()
            before_uuids = {g.get("game_uuid") for g in before}
            busy = {}
            for g in before:
                for p in (g.get("players") or []):
                    pid = p.get("account_id")
                    if pid in wanted and pid not in busy:
                        busy[pid] = p.get("nickname") or str(pid)
            if busy:
                return ("开赛失败: 以下玩家已在进行中的对局里: "
                        + ",".join(busy.values())
                        + "\n请等这局结束后再开，或先用 %大厅 查看当前对局。")

            client.create_game_plan(
                uid, season, account_list,
                ai_level=ai_level,
                init_points=init_points,
                remark=remark,
                shuffle_seats=shuffle_seats,
            )
            extra = f" | 标签: {remark}" if remark else ""
            extra += " | 固定座位" if not shuffle_seats else ""

            # 接口返回成功不等于真的开局：必须确认出现了【新的】对局
            # 用 game_uuid 排除开赛前就存在的旧局，否则"重复开赛"会被误判为成功
            seen_new = False
            if wanted:
                for _ in range(10):
                    for g in _all_running():
                        if g.get("game_uuid") in before_uuids:
                            continue
                        ids = {p.get("account_id") for p in (g.get("players") or [])}
                        if ids & wanted:
                            seen_new = True
                            break
                    if seen_new:
                        break
                    time.sleep(2)
                if not seen_new:
                    return ("开赛请求已被接口接受，但暂未检测到新对局开始。\n"
                            "可能所选玩家在待开始的计划中，或接口未真正创建，"
                            "请用 %大厅 确认，不要重复开赛。")
            return "开赛成功! 玩家: " + ",".join(names) + msg_suffix + extra
        except ApiError as e:
            msg = str(e)
            if "ERR_CONTEST_PLAYER_IN_PLAN" in msg or "2543" in msg:
                return "开赛失败: 所选玩家已在待开始的对局计划中\n可先等待对局开始，或检查对局计划列表"
            return "开赛失败: " + msg
        except Exception as e:
            return "开赛失败: " + str(e)

    def _do_game_control(self, client, uid: int, cmd: str, param: str) -> str:
        # 暂停/恢复/终止对局: %暂停 [game_uuid] 或自动取当前对局
        try:
            game_uuid = param.strip()
            if not game_uuid:
                # 自动取当前进行中的对局
                running = client.fetch_running_game_list(uid, self._get_active_season(client, uid))
                if not running:
                    return "当前没有进行中的对局"
                game_uuid = running[0].get("game_uuid") or ""
                players = [p.get("nickname", "?") for p in running[0].get("players", []) if p]
                if players:
                    prefix = "对局(" + "/".join(players) + "): "
                else:
                    prefix = f"对局 {game_uuid[:20]}: "
            else:
                prefix = ""

            if cmd == "暂停":
                client.pause_contest_running_game(uid, game_uuid)
                return prefix + "已暂停对局 " + game_uuid[:20]
            elif cmd == "恢复":
                client.resume_contest_running_game(uid, game_uuid)
                return prefix + "已恢复对局 " + game_uuid[:20]
            elif cmd == "终止":
                client.terminate_contest_running_game(uid, game_uuid)
                return prefix + "已终止对局 " + game_uuid[:20]
            return "未知操作"
        except Exception as e:
            return cmd + "失败: " + str(e)

    # ---------- 对局开始/结束播报（每群独立） ----------
    def _load_bcast(self):
        self._bcast_state = {}
        if BCAST_FILE.exists():
            try:
                self._bcast_state = json.loads(BCAST_FILE.read_text(encoding="utf-8"))
            except Exception:
                self._bcast_state = {}
        # 状态文件损坏（如非 dict / 半写入）时退回空状态，下一轮自动重建基线，
        # 不会因异常反复重播。
        if not isinstance(self._bcast_state, dict):
            self._bcast_state = {}

    def _save_bcast(self):
        try:
            _write_json(BCAST_FILE, self._bcast_state)
        except Exception:
            pass

    def _ensure_bcast(self):
        """启动播报轮询线程（幂等）；对局播报关闭时不启动。

        指令线程与初始化都可能调用，必须用锁保证全局只有一个轮询线程；
        两个线程各自持有状态副本会造成同一条播报被推送多次。
        """
        with self._bcast_lock:
            if not self.account_cfg.get("broadcast_enabled", True):
                return
            if self._bcast_thread and self._bcast_thread.is_alive():
                return
            self._bcast_stop.clear()
            self._bcast_thread = threading.Thread(
                target=self._bcast_loop, daemon=True, name="mjdhs-broadcast")
            self._bcast_thread.start()

    def _resolve_uid(self, cid) -> int:
        """contest_id -> unique_id（带缓存，避免每轮都拉全量赛事列表）"""
        cached = self._uid_cache.get(cid)
        if cached:
            return cached
        uid = self._resolve_unique_id(cid)
        if uid:
            self._uid_cache[cid] = uid
        return uid

    @staticmethod
    def _fmt_time(ts) -> str:
        """UTC+8 时间，格式同 mjdhs 的 moment.format('H:mm:ss')（小时不补零）"""
        try:
            if not ts:
                return ""
            t = time.localtime(float(ts) + 8 * 3600)
            return f"{t.tm_hour}:{t.tm_min:02d}:{t.tm_sec:02d}"
        except Exception:
            return ""

    def _poll_interval(self) -> int:
        try:
            return max(int(self.account_cfg.get("poll_interval", 10) or 10), 3)
        except (TypeError, ValueError):
            return 10

    def _bcast_loop(self):
        interval = self._poll_interval()
        logger.info(f"[mjdhs] 播报轮询已启动（每{interval}秒检查进行中对局与已完赛牌谱）")
        while not self._bcast_stop.wait(interval):
            interval = self._poll_interval()
            try:
                self._bcast_tick()
            except Exception as e:
                logger.warning(f"[mjdhs] 播报轮询异常: {e}")

    def _bcast_tick(self):
        # 先按赛事聚合本轮要推送的会话：同一赛事只拉一次接口、只算一次状态，
        # 再把同一条播报发给所有绑定该赛事且开启播报的群。
        # 旧写法按 gid 遍历，状态却按 cid 共享，先处理的群把 uuid 记入 ended 后，
        # 后面的群会被去重跳过，结果只有第一个群能收到播报。
        targets = {}
        for gid, ent in list(self.db.items()):
            if isinstance(ent, dict) and ent.get("broadcast", True) is False:
                continue  # 本群已关闭播报（不影响其它群）
            cid = self._entry_cid(ent)
            if not cid:
                continue
            session_str = (ent or {}).get("session") if isinstance(ent, dict) else None
            if not session_str:
                continue  # 老绑定记录还没补录 session，等群里下一条消息
            bucket = targets.setdefault(cid, [])
            if session_str not in bucket:
                bucket.append(session_str)  # 同一个会话只推一次

        client = None
        for cid, sessions in targets.items():
            try:
                uid = self._resolve_uid(cid)
                if not uid:
                    continue
                if client is None:
                    client = self._get_client()
                season = self._get_active_season(client, uid)
                running = client.fetch_running_game_list(uid, season) or []
                records = client.fetch_game_records(uid, season, limit=20) or []
            except Exception as e:
                logger.warning(f"[mjdhs] 播报 {cid} 查询失败: {e}")
                continue

            key = str(cid)
            st = self._bcast_state.setdefault(
                key, {"running": [], "ended": [], "seeded": False,
                      "v": BCAST_STATE_VERSION})
            running_uuids = [g.get("game_uuid") for g in running if g.get("game_uuid")]
            ended_uuids = [r.get("uuid") for r in records if r.get("uuid")]

            # 首次轮询 / 旧版状态升级：只重建基线，不补播历史牌谱。
            # 旧版 ended 是无序且被截断到 50 条的，会持续把近期牌谱判成新对局；
            # 升级后直接重新基线，可在重启后立刻止住重复播报。
            if not st.get("seeded") or st.get("v") != BCAST_STATE_VERSION:
                st["running"] = running_uuids
                st["ended"] = ended_uuids[-BCAST_ENDED_KEEP:]
                st["pending_terminate"] = {}
                st["seeded"] = True
                st["v"] = BCAST_STATE_VERSION
                self._save_bcast()
                logger.info(f"[mjdhs] 播报基线已重建（赛事 {cid}，{len(st['ended'])} 条历史牌谱不补播）")
                continue

            # 一次状态计算，多会话分发；_announce 内部已吞掉发送异常，
            # 某个群发送失败不会连累其它群。
            def emit(_session, text, _sessions=tuple(sessions)):
                for s in _sessions:
                    self._announce(s, text)

            first = sessions[0]
            self._bcast_starts(first, running, st, emit)
            try:
                self._bcast_ends(first, running_uuids, ended_uuids, records, st, emit)
            finally:
                # 即使结束判定抛错也推进基线，避免下一轮重复播报"对局开始"
                st["running"] = running_uuids
                self._save_bcast()

    @staticmethod
    def _names_of(players) -> list:
        """mjdhs 写法: player.nickname ? nickname : '电脑'"""
        out = []
        for p in players or []:
            if not isinstance(p, dict):
                continue
            out.append(p.get("nickname") or "电脑")
        return out

    def _bcast_starts(self, session_str, running, st, emit=None):
        """emit 由 _bcast_tick 注入，用于把同一条播报分发给多个群。"""
        emit = emit or self._announce
        known = set(st.get("running") or [])
        for g in running:
            guuid = g.get("game_uuid")
            if not guuid or guuid in known:
                continue
            names = self._names_of(g.get("players"))
            # mjdhs: '对局开始: ' + players.join(',')
            msg = "对局开始: " + (",".join(names) if names else str(guuid)[:16])
            emit(session_str, msg)

    def _bcast_ends(self, session_str, running_uuids, ended_uuids, records, st, emit=None):
        """emit 由 _bcast_tick 注入，用于把同一条播报分发给多个群。"""
        emit = emit or self._announce
        # ended 必须始终保持"按播报先后排列"的有序列表。
        # 旧写法 list(set(ended))[-50:] 会打乱顺序：历史超过 50 条后，每轮截断
        # 保留的是随机 50 条，被挤出去的近期牌谱下一轮又变成"新对局"被重播，
        # 且重播本身又改变集合大小，形成无限循环——这正是刷屏重复播报的根因。
        ended = list(st.get("ended") or [])
        ended_set = set(ended)
        announced = set()  # 本轮已播报，防止接口返回重复记录时同局播两次
        pending = st.get("pending_terminate") or {}

        # 1) 正常结束：来自牌谱（对局结束: /?paipu=...）
        for r in records:
            ruuid = r.get("uuid")
            if not ruuid or ruuid in ended_set or ruuid in announced:
                continue
            emit(session_str, self._format_end(r))
            announced.add(ruuid)
            ended.append(ruuid)
            ended_set.add(ruuid)
            pending.pop(ruuid, None)  # 已正常结束，取消待定终止

        # 2) 进行中的对局消失：留一个轮询周期确认是否真被终止
        #    （牌谱同步有延迟，直接判终止会把"刚打完的正常对局"误报成"被终止"）
        still_running = set(running_uuids)
        known_ended = ended_set | set(ended_uuids)
        # 2a) 先结算上一轮挂起的对局。必须遍历 pending 本身：
        #     st["running"] 在每轮末尾就被刷新成当前在跑的列表，下一轮已看不到
        #     消失的 uuid，旧写法会让待定项永远等不到第二次判定（终止播报从不触发）。
        for guuid in list(pending):
            if guuid in known_ended or guuid in still_running:
                pending.pop(guuid, None)  # 牌谱已同步(正常结束)或又回到对局中
            else:
                # 连续两轮都不在牌谱 → 确认是被终止
                emit(session_str, f"对局结束: /?paipu={guuid}\n对局被终止")
                ended.append(guuid)
                ended_set.add(guuid)
                pending.pop(guuid, None)
        # 2b) 本轮新消失、且牌谱里还没有的对局，挂起到下一轮再判
        for guuid in list(st.get("running") or []):
            if guuid in still_running or guuid in known_ended or guuid in pending:
                continue
            pending[guuid] = 1

        # 尾部 = 最近播报的 N 条。N 远大于每轮拉取的 20 条窗口，
        # 保证窗口内的 uuid 不会被挤出，也就不会被重新播报。
        st["ended"] = ended[-BCAST_ENDED_KEEP:]
        st["pending_terminate"] = pending
        st["running"] = running_uuids

    def _format_end(self, rec) -> str:
        """完全对齐 mjdhs 的 NotifyContestGameEnd 拼装:
        对局结束: /?paipu=<uuid>
        H:mm:ss - H:mm:ss
        昵称 part_point_1   （head.accounts 里按 seat 匹配，匹配不到就是 电脑）
        """
        uuid = rec.get("uuid") or ""
        lines = [f"对局结束: /?paipu={uuid}"]

        head = rec.get("head") if isinstance(rec.get("head"), dict) else {}
        accounts = rec.get("accounts") or head.get("accounts") or []
        result = rec.get("result") or head.get("result") or {}
        players = result.get("players") if isinstance(result, dict) else None

        if not players:
            lines.append("请求结果时遇到网络错误")
            return "\n".join(lines)

        name_by_seat = {}
        for a in accounts:
            if isinstance(a, dict) and a.get("seat") is not None:
                name_by_seat[a.get("seat")] = a.get("nickname") or "电脑"

        start = rec.get("start_time") or head.get("start_time")
        end = rec.get("end_time") or head.get("end_time")
        if start and end:
            lines.append(f"{self._fmt_time(start)} - {self._fmt_time(end)}")

        for p in players:
            nick = name_by_seat.get(p.get("seat")) or "电脑"
            lines.append(f"{nick} {p.get('part_point_1')}")
        return "\n".join(lines)

    def _announce(self, session_str, text):
        """从播报线程把消息送到绑定的群（跨线程调度到主事件循环）"""
        try:
            chain = MessageChain([Plain(text)])
            loop = self._main_loop
            if loop and loop.is_running():
                fut = asyncio.run_coroutine_threadsafe(
                    self.context.send_message(session_str, chain), loop)
                fut.add_done_callback(
                    lambda f, s=session_str: _log_send_failure(f, s))
            else:
                asyncio.run(self.context.send_message(session_str, chain))
            logger.info(f"[mjdhs] 已播报到 {session_str}: {text.splitlines()[0]}")
        except Exception as e:
            logger.warning(f"[mjdhs] 播报发送失败 {session_str}: {e}")

    def _format_config(self) -> str:
        acct = self.account_cfg.get("account", "")
        pwd = self.account_cfg.get("password", "")
        pwd_masked = pwd[:3] + "***" if len(pwd) > 3 else "***"
        admins = self._admin_ids()
        mode = self.account_cfg.get("admin_mode", "any")
        mode_text = "只认白名单" if mode == "strict" else "白名单+群管理/admins_id"
        return ("【雀魂配置】\n账号: " + (acct or "(未设置)") + "\n密码: " + (pwd_masked if pwd else "(未设置)")
                + "\n可修改的人(admin_ids): " + (", ".join(admins) if admins else "(未设置→走原有管理员判断)")
                + "\n管理模式: " + mode_text
                + "\n改管理员: %配置 管理 123 456 / %配置 管理 清空")

    def _do_config(self, param: str) -> str:
        key_map = {"账号": "account", "密码": "password", "account": "account", "password": "password",
                   "管理": "admin_ids", "管理员": "admin_ids", "白名单": "admin_ids",
                   "模式": "admin_mode", "admin_mode": "admin_mode"}
        tokens = param.split()
        updates = []
        i = 0
        while i < len(tokens):
            t = tokens[i]
            key = key_map.get(t, "")
            if key in ("account", "password") and i + 1 < len(tokens):
                updates.append((key, tokens[i + 1]))
                i += 1
            elif key == "admin_ids":
                ids = []
                j = i + 1
                while j < len(tokens) and tokens[j] not in key_map:
                    ids.append(tokens[j])
                    j += 1
                if not ids:
                    return "用法: %配置 管理 <id...> / %配置 管理 清空"
                updates.append((key, ids))
                i = j - 1
            elif key == "admin_mode" and i + 1 < len(tokens):
                if tokens[i + 1] not in ("any", "strict"):
                    return "模式只能是 any 或 strict"
                updates.append((key, tokens[i + 1]))
                i += 1
            elif "=" in t:
                k, v = t.split("=", 1)
                if k in ("account", "password"):
                    updates.append((k, v))
            i += 1
        if not updates:
            return ("用法: %配置 账号 xxx 密码 xxx\n"
                    "       %配置 管理 123 456 (或 清空)\n"
                    "       %配置 模式 any/strict")
        for k, v in updates:
            if k == "admin_ids":
                if (isinstance(v, list) and len(v) == 1 and str(v[0]).lower() in ("清空", "clear")) \
                        or str(v).lower() in ("清空", "clear"):
                    self.account_cfg["admin_ids"] = []
                else:
                    cur = self._admin_ids()
                    for x in v:
                        s = str(x).strip()
                        if s and s not in cur:
                            cur.append(s)
                    self.account_cfg["admin_ids"] = cur
            else:
                self.account_cfg[k] = v
        with self._lock:
            self._client = None  # 重新登录
        self._save_config()
        if updates and updates[0][0] in ("account", "password"):
            return "配置已更新，将使用新账号登录"
        return "权限配置已更新（立即生效，无需重启）"

    async def terminate(self):
        self._bcast_stop.set()
        # 等旧轮询线程真正退出再卸载，否则热重载后新旧两个线程会同时播报同一条消息
        t = self._bcast_thread
        if t and t.is_alive() and t is not threading.current_thread():
            try:
                await asyncio.to_thread(t.join, 2)
            except Exception:
                pass
        try:
            self.context.unregister_all()
        except Exception:
            pass
        await super().terminate()

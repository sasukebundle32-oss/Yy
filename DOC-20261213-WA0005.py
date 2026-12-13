import sys, asyncio, httpx, random, json, socket, struct, time, os, uuid, threading
import itertools, secrets, traceback, base64, collections, math
import requests, hmac, string, hashlib
from datetime import datetime
from typing import Dict, List, Optional, Tuple, Any

# ===================== EMBEDDED MODULES (single-file merge) =====================
import types as _types, zlib as _zlib
def _embed(name, blob_b64):
    try:
        m = _types.ModuleType(name)
        m.__file__ = "<embedded %s>" % name
        sys.modules[name] = m
        exec(compile(_zlib.decompress(base64.b64decode(blob_b64)).decode("utf-8"), m.__file__, "exec"), m.__dict__)
        return m
    except Exception as _e:
        sys.modules.pop(name, None)
        print("[!] embed %s failed: %r  (try: pip install -U protobuf)" % (name, _e))
        return None
try:
    from google.protobuf import runtime_version as _rv_probe
except Exception:
    try:
        import google.protobuf as _gp
        _rvm = _types.ModuleType("google.protobuf.runtime_version")
        class _Dom: PUBLIC = 0
        _rvm.Domain = _Dom
        _rvm.ValidateProtobufRuntimeVersion = lambda *a, **k: None
        sys.modules["google.protobuf.runtime_version"] = _rvm
        _gp.runtime_version = _rvm
    except Exception:
        pass
def _import_or_embed(name, blob_b64):
    try:
        return __import__(name)
    except Exception:
        return _embed(name, blob_b64)

ADMIN_NAME = "—͟͞͞ 𝙉 𝙊 𝙃 𝙀 𝘼 𝙍 𝙏 Xx"
_B_StartMatch_pb2 = (
    "eNqlU1FvmzAQfudXMDSJVKpQgDZpJ/UhTbKt0tpFIe3LmCwDlwwJbGQ7Fd2vn21MoTSKoi4P8fnuvu873x2O43wDAgwLyOyKUUFTWtjJfrsFZq"
    "c0A89xHGvLaGnvKN0V4OkkmWDnZUWZsDPgKcsrQZmNuY2664koVFGp+BaqfUfxbE9EXgJ6BsZzSjR+4DuK5y9lQguUYYETzEHjB76DeC8nAhjB"
    "RUuU7PMig+btxrYEe/li2fI3LMl7wkUu+WFl6NZN/KkJjzToIHBBS5wTb/V4++Nufv6aN+3M8LKz/c503Z4dCczEPRbpn+ZBrg6dWVCnUAl7qQ"
    "8p11RfYc4ty1J9QVli37zrkLeALd4XYnQm0xbLaL6+W21+rlXmYJZdpjfLsghYLhvxF7KveQGjxI1JXPvjYXWxE9eQxvXYl3Gmo4+LlU6Q6cFn"
    "hRpfqL7I65W0A1slj+RfEtdhIL0T7w3MI8DlovsyguM6uTDc9XjaBSQsDLUzYbCTzUBFzoVRmCqFsK8AhxXMGRjCiSaEuJ6ERQ5EtHM1tOm7wo"
    "/Ths0D/Ot+8UZLqijnpCneCIRGQL0Df+qjwgblmwoZlFTAoLyrFp0oYj2b0JUzR7uCJrjgcuDGkpvQfgXerTrvgXO8gxnJlmRfLl63go+6fTm3"
    "W6IhekOrHkSSGLq36N5aoyoJ3D5fvrUJFf199NBjtERz1DFEat27q4cKijPIENXfgnrdAyUgc1raXy6KNrP1Rk1ntpl/d397iL/uNOKqnJvAPx"
    "0BJLsJLqdHAOhhGW2WC/+g1PQDyNMlzRkclPav/4NC1xAEpxOEhzsdXHycou3DP6a+Ya0="
)

_B_message_ids = (
    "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"
    "4R/99/+/9UrSbN"
)

_B_thunderFF_pb2 = (
    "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"
)

_B_infoClan_pb2 = (
    "eNqVVmtv4jgU/c6viNhdwWqrqCG8ZqV+oJSp0La0E2il0bKKnOSS8TaxM7bp0P31YzsPEjfMMkgQYp977uv40e12b4EAQwIiK2NU0JAmVrDf7Y"
    "BZIY3A7na7nR2jqRVTGidga5AEWDjNKBNWBDxkOBOUWYhb/vH1TCs/o9Jj01SP/dCe7YnAKfivwDimRNsbYz+0529pQBM/QgIFiIO2N8Za7W1M"
    "BDCCkpIo2OMkgjz34n/HjMR+RgmWtPBYsHj5/HM+3e9Y8vPO6IamCBP78en6bjm/0JhJ/nBH+dPJH71e8cRkR+cJInm0vc7vnU5HZeVHgXX1Lj"
    "/7BnZon4i+gt0s1nNv+bh58BTS6MQRac+iaA0My3z+g+gjTqAf9LZke7iEpvNt9w89PL1VNfHg6/bgDOT7To9OYjW6jOTgVL46lvrpyx+3gIGG"
    "jWPEgKACNahQo213ewh2akzihHaxlO6bxtvD2JXxtHgZ5kDnMg+xAK5QCoYrUQCVGxKiTMiGPOGScPiO0FHhhJLrDl4hKWCjAsbee5VfJ0MhFm"
    "8FdmxgNWEKaQBstU8L0MQAjfMGaDJZ/FeU3IP4QvMwhQF2NTiQYBn0eJT3Wcqt4A6amZe15AmNUYkJ2zEM4pKHNRBMz4+ku4GKUbmOi0o7w/bw"
    "vlBC2SOVi41rYM+A6YYkiItZKPCrJuufLjMDufZmKpjphYEaSRQTVKBEMxWd+LW9wt8AXpK3OvC3CigVCUqRjobu7nXPrhHHYU2ZgZ509/i0Jo"
    "/9cQqFuFRuDJu3zBSnkSjB4Qs5Stj93yYdldloU1KTriHHMn4lnEPWrsbLUGOGDJGXAgFtzVPztQbLkjVQZTD4BYpaOaN2qSgV3NEYk7zB6ntq"
    "O1HF5F4VmGMGNtSwsILV43N27WXngDitNpmanqUg0KQSRJALYkEEU8IZ/KIWdlCTR1MNsv+udmK3C+nEFuee6AVNwNizjCz+lZlucCWe0bn635"
    "Kz1lNtY2mpNZVFwcFemLuHrOFf5WoY6tWQM8pun72eykpldakN2sskjmvMbduH1enMBUqzd7WUvZ4GZa8dpzqQPOAZJRwKlkixxLXTqq3pxDbO"
    "M20m11l+DDRycGtauQxtQ2MyrLLGzerxepYGR9m2qshlpwgchAffEIvKhXYsQKBLrM59tydvE36c0AAlXF4lin/yjlHejuxr9bwHzlEMMxItyD"
    "69qe4bvH+8iVxYJZFpvaFZzUSSFHRN6+o+5GfBoFdnwzuLUFG/59j+03rhz/2j/fpPeak6vtp+QlEEkU/1calyW1ECElPS/t3zb5+Wdzfe4lPv"
    "H9vn1TXJl6Jh4sqZngUGEl2NnRbocvXxoZV4PDwPrZjdqdsE3y/urxfe9Wy9nJ904E7HP2OkMxiM2kwWq433uT2JwfRcA8U/+WDwz+ab5fNy8/"
    "nu4baVf/Jhcq6B4p9OBieK6i3Wjw+r9aLVy3Qy+jkz5cu5dIad79BZlJk="
)

_B_reqClan_pb2 = (
    "eNqNUV1r2zAUffevEH6xC0UkzZaOQR7SxCuFZQtxWyjzELJ1HQSy5EnKSPbrJ3/FjltK9SBdHZ1zdD98378HCZpaYKjUyqpMCZQe8hw0yhQD7P"
    "u+l2tVoL1SewG4JjkC4kWptEUMTKZ5aZVG1CDSXz+oIqVyP15Ka+xdvT5Iywsgf0EbrmStH2Hv6s2pSJUgjFqaUgO1foS9qcdcWtCSis4oPXDB"
    "oKm9jT2rT1895NY4JfxMBXf+sG3tds37c/Mc1qI3hWtVUC7x9unu+8Pq+syb9+Fs0seDMAgGsYY/K0FlU01Q41ceHDMoLYrqw/3VpF5SYzzPq5"
    "pCWIoWr9qD15DTg7DhlaOto3i1e9g+/txVzNEgeyZeMhaD5q4L/4B94wLCNEhkoi8SS/zkOM0cbDenDRhD9+CAm+Q4yR14nNwmx/mcg2Bk6vAv"
    "DpmiagvdNnNvFXNeO80ClxzZC5VSYVxmbeRS7maF76qz/WUpWSQPxfqcvgn7wq5RZzRWP6pyIHEmrd2lums+KdObYGjGcySVHXYNk6c4IivSy+"
    "NqKP0VE6EoA0ZUPbGqtB9KguN0tr8CsnnZRHG8vI+C35iYc9eJsVTbxfT2Y2yQbPHps/cfvuprdA=="
)



_import_or_embed("StartMatch_pb2", _B_StartMatch_pb2)
_import_or_embed("message_ids", _B_message_ids)
_import_or_embed("thunderFF_pb2", _B_thunderFF_pb2)
_import_or_embed("infoClan_pb2", _B_infoClan_pb2)
_import_or_embed("reqClan_pb2", _B_reqClan_pb2)
sys.modules["team_pb2"] = sys.modules["thunderFF_pb2"]
sys.modules["ff_pb2"] = sys.modules["thunderFF_pb2"]
# team_proto / ff_proto were thin aliases of team_pb2 / ff_pb2
sys.modules["team_proto"] = sys.modules["thunderFF_pb2"]
sys.modules["ff_proto"] = sys.modules["thunderFF_pb2"]

_miss = []
for _m, _pk in (("httpx","httpx"),("requests","requests"),("Crypto","pycryptodome"),("google","protobuf"),("protobuf_decoder","protobuf-decoder")):
    try: __import__(_m)
    except Exception: _miss.append(_pk)
if _miss:
    print("\n[!] Missing packages. Run once, then start again:\n    pip install " + " ".join(_miss) + "\n")
    sys.exit(1)
if sys.platform == 'win32':
    try:
        if hasattr(sys.stdout, 'reconfigure'):
            sys.stdout.reconfigure(encoding='utf-8', errors='replace')
            sys.stderr.reconfigure(encoding='utf-8', errors='replace')
    except Exception:
        pass
else:
    try:
        import resource
        _soft_fd, _hard_fd = resource.getrlimit(resource.RLIMIT_NOFILE)
        _target_fd = min(65535, _hard_fd) if _hard_fd and _hard_fd > 0 else 65535
        if _soft_fd < _target_fd:
            resource.setrlimit(resource.RLIMIT_NOFILE, (_target_fd, _hard_fd))
    except Exception:
        pass
    try:
        import uvloop
        uvloop.install()
    except Exception:
        pass
import warnings
warnings.filterwarnings('ignore')
try:
    import urllib3
    urllib3.disable_warnings()
except Exception:
    pass
try:
    from google_play_scraper import app as play_scraper
except Exception:
    def play_scraper(*a, **k):
        raise RuntimeError('google_play_scraper not installed')
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad
from protobuf_decoder.protobuf_decoder import Parser
from message_ids import MESSAGE_ID_TO_NAME
try:
    import team_pb2 as team_proto
    import ff_pb2 as ff_proto
except ImportError:
    import team_proto
    import ff_proto
import thunderFF_pb2
try:
    import reqClan_pb2
    _CLAN_PB_AVAILABLE = True
except Exception:
    _CLAN_PB_AVAILABLE = False

_UI_DASHBOARD_ACTIVE = False
MAX_SQUAD_FAILS_RECONNECT = 6
MAX_TOTAL_MATCHES = 0

class _StubState:

    def __init__(self):
        self.accounts = {}
        self.account_workers = {}
        self.account_credentials = {}
        self.refresh_callbacks = {}
        self.auth_to_game_id = {}
        self.game_to_auth_id = {}
        self.logs = []
        self.groups_created = 0
        self.matches_started = 0
        self.matches_completed = 0
        self.started_match_keys = set()
        self.completed_match_keys = set()
        self.reconnect_cycles = 0
        self.last_event = "Starting bots..."

    def log(self, msg="", level="info", *a, **k):
        if msg:
            self.last_event = str(msg).strip()[:64]

    def register_account(self, **k):
        uid = str(k.get("uid") or "")
        auth_uid = str(k.get("auth_uid") or "")
        if not uid:
            return
        if auth_uid:
            self.auth_to_game_id[auth_uid] = uid
            self.game_to_auth_id[uid] = auth_uid
            if auth_uid != uid and auth_uid in self.accounts:
                self.accounts.pop(auth_uid, None)
        acc = self.accounts.setdefault(uid, {"uid": uid, "status": "CONNECTING", "active_matches": 0})
        for key in ("nickname", "region", "level", "exp", "likes", "token"):
            if key in k and k[key] is not None:
                acc[key] = k[key]

    def update_status(self, uid, status, active_matches=None, *a, **k):
        canon = self.auth_to_game_id.get(str(uid), str(uid))
        acc = self.accounts.setdefault(canon, {"uid": canon, "status": "OFFLINE", "active_matches": 0})
        acc["status"] = str(status)
        if active_matches is not None:
            acc["active_matches"] = int(active_matches)

    def update_exp(self, uid, exp, level=None, *a, **k):
        canon = self.auth_to_game_id.get(str(uid), str(uid))
        if canon in self.accounts:
            self.accounts[canon]["exp"] = exp
            if level is not None:
                self.accounts[canon]["level"] = level

    def increment_group_created(self):
        self.groups_created += 1

    def increment_reconnect_cycle(self):
        self.reconnect_cycles += 1

    def increment_match(self, *a, match_key=None, **k):
        if match_key is not None:
            if match_key in self.completed_match_keys:
                return
            self.completed_match_keys.add(match_key)
        self.matches_completed += 1

    def increment_match_started(self, *a, **k):
        self.matches_started += 1

    def claim_match_slot(self, limit: int = 0, match_key=None) -> bool:
        if match_key is not None and match_key in self.started_match_keys:
            return True
        if limit > 0 and self.matches_started >= limit:
            return False
        if match_key is not None:
            self.started_match_keys.add(match_key)
        self.matches_started += 1
        return True

    def get_dashboard_stats(self):
        online = 0
        for acc in list(self.accounts.values()):
            st = str(acc.get("status", "OFFLINE")).upper()
            if st not in ("OFFLINE", "CONNECTING", "ERROR", "PAUSED"):
                online += 1
        return online, self.groups_created, self.matches_started, self.matches_completed

    def is_paused(self, *a):
        return False

    def toggle_pause(self, *a):
        return False

    def register_writer(self, *a, **k):
        pass

    def unregister_writer(self, *a, **k):
        pass

    def close_writers_for_account(self, *a, **k):
        pass
bot_state = _StubState()

def set_bot_state(state):
    global bot_state
    bot_state = state

async def start_web_dashboard(*a, **k):
    return None
HEX_KEY = '2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3'
API_KEY = HEX_KEY.encode()
REGION_LANG = {'ME': 'ar', 'IND': 'hi', 'ID': 'id', 'VN': 'vi', 'TH': 'th', 'BD': 'bn', 'PK': 'ur', 'TW': 'zh', 'RU': 'ru', 'SAC': 'es', 'BR': 'pt', 'NA': 'pt', 'SG': 'pt', 'US': 'pt'}
WEB_HOST = '0.0.0.0'
WEB_PORT = 20333
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
ACCOUNTS_FILE = os.path.join(CURRENT_DIR, "accounts.json")
ACCOUNTS_TXT_FILE = os.path.join(CURRENT_DIR, "accounts.txt")
TOKEN_CACHE_FILE = os.path.join(CURRENT_DIR, 'token_cache.json')
DEVICES_FILE = os.path.join(CURRENT_DIR, 'devices.json')
CLAN_STATE_FILE = os.path.join(CURRENT_DIR, 'clan_state.json')
GLORY_FILE = os.path.join(CURRENT_DIR, 'glory.json')
TEAMS_DIR = os.path.join(CURRENT_DIR, 'teams')
TOKEN_CACHE_TTL = 21600
START_MATCH_INTERVAL = 0.15
NEW_MATCH_DELAY = 0.005
MAX_CONCURRENT_MATCHES = 0
MAX_MATCH_DURATION = 1500
MATCH_IDLE_TIMEOUT = 22.0
EXP_REFRESH_INTERVAL = 30.0
EXP_REFRESH_AFTER_MATCH_DELAY = 4.0
MAX_CONSECUTIVE_PARSE_FAILURES = 5
NON_MATCH_RECONNECT_DELAY = 0.1
BR_MODE_ID = 1
BR_MAP_ID = 1
ANTI_AFK_MIN_INTERVAL = 1.8
ANTI_AFK_MAX_INTERVAL = 3.5
MATCH_SEARCH_TIMEOUT = 45.0
MATCH_WATCHDOG_CHECK = 10.0
REGION_ROTATION_LIST = ['ID', 'SG', 'TH', 'MY', 'VN', 'PH']
REGION_ROTATE_EVERY_N = 2
MAX_SEARCH_ATTEMPTS = 12
SAFE_PLAY_MODE = True
BYPASS_TIMING_JITTER = True
BYPASS_PACKET_JITTER = True
BYPASS_HELLO_DELAY = True
BYPASS_KA_JITTER = True
ENABLE_SPEED_MOVEMENT = False
MOVEMENT_SPEED_MIN = 1.0
MOVEMENT_SPEED_MAX = 1.4
MOVEMENT_PATTERN = 'circle'
MOVEMENT_TICK_MS = 240
MOVEMENT_RADIUS = 180
MOVEMENT_UPDATE_SPEED_EVERY = 4.0
MOVEMENT_STATE_IDLE_CHANCE = 0.1
MOVEMENT_STATE_WALK_CHANCE = 0.28
MOVEMENT_STATE_RUN_CHANCE = 0.32
MOVEMENT_STATE_SPRINT_CHANCE = 0.1
MOVEMENT_STATE_JUMP_CHANCE = 0.08
MOVEMENT_STATE_CROUCH_CHANCE = 0.06
MOVEMENT_STATE_PRONE_CHANCE = 0.06
ENABLE_HTTP_PING = True
PING_INTERVAL = 20.0
PING_TIMEOUT = 8.0
PING_URL = 'https://loginbp.ppmainecoonghj.com/Ping'
PING_REAL_IP = '103.109.214.211'
FALLBACK_UID = ''
FALLBACK_PASSWORD = ''
TEAM_MODE = True
TEAM_SIZE = 4
TEAM_BOTS = 4
USER_GAME_UID = ''
CLAN_ID = ''
AUTO_JOIN_CLAN = False
TEAM_PEER_WAIT_TIMEOUT = 10.0
TEAM_CREATE_WAIT = 0.2
TEAM_INVITE_CYCLE_WAIT = 0.2
TEAM_INVITE_MAX_TIME = 30.0
TEAM_HEARTBEAT_INTERVAL = 0.8
TEAM_IDLE_ITERS_TEAM = 340
TEAM_MEMBER_START_DELAY = 0.15
TEAM_FINAL_WAIT = 0.1
TEAM_READY_DELAY = 0.1
_accept_friend_request = True
DEBUG_TEAM_PACKETS = False

def bypass_jitter(base, spread=0.35):
    if not (SAFE_PLAY_MODE and BYPASS_TIMING_JITTER):
        return base
    return max(0.02, base + random.uniform(-spread, spread))

def bypass_packet_jitter(base, spread_ratio=0.35):
    if not (SAFE_PLAY_MODE and BYPASS_PACKET_JITTER):
        return base
    return max(0.05, base + random.uniform(-base * spread_ratio, base * spread_ratio))

def bypass_hello_delay():
    if not (SAFE_PLAY_MODE and BYPASS_HELLO_DELAY):
        return 0.0
    return random.uniform(0.005, 0.02)

def bypass_ka_jitter(base=3.0):
    if not (SAFE_PLAY_MODE and BYPASS_KA_JITTER):
        return base
    return max(2.0, base + random.uniform(-0.5, 0.8))

def bypass_human_reconnect_delay(attempt):
    if not (SAFE_PLAY_MODE and BYPASS_TIMING_JITTER):
        return min(attempt * 0.15, 0.5)
    return max(0.05, min(attempt * 0.15, 0.5) + random.uniform(-0.04, 0.08))
GEN_uVer = '2018.4.12f1'
GEN_GameVer = '1.132.21'
GEN_ReleaseVer = 'OB55'
GEN_UaUnity = f'UnityPlayer/{GEN_uVer} (UnityWebRequest/1.0, libcurl/8.5.0-DEV)'
GEN_Hkey = '2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3'
GEN_Akey = GEN_Hkey.encode()
GEN_SharedCookie = 'datadome=nmP601L~4DvFBNemgIhE2d3Y~tR68_GHUaV8WhUdKLhjg74S_YsRWpOCnYL8cNtz58Olr_SEm1GSttQImpJO1j15k2AGGY~bFDp0hfrk6p0Dv_JZSGXJUGhhY_QsQ~5H'
GEN_UserAgents = ['GarenaMSDK/4.0.44(Redmi Note 12 Pro;Android 13;bn;BD;app 1.132.21 2019121229;)', 'GarenaMSDK/4.0.44(Samsung SM-M135F;Android 13;bn;BD;app 1.132.21 2019121229;)', 'GarenaMSDK/4.0.44(Realme RMX3630;Android 12;bn;BD;app 1.132.21 2019121229;)', 'GarenaMSDK/4.0.44(Vivo V2149;Android 13;en;BD;app 1.132.21 2019121229;)', 'GarenaMSDK/4.0.44(OnePlus CPH2411;Android 13;en;BD;app 1.132.21 2019121229;)']
GEN_GgreBlob = bytes.fromhex('47475245010101006d020000b260ee08e1f86b4c57f9c70f86bba26ed5d1436bcf52e142db3249d905eded757764991ca31a8373cdd26eab91b80f3f1f6f262f4f10b895d7b6937ddba30a27197453890e9da49373f736c679b8254e2f8e1623e91084a5fdd5374fe478ff99e010834553fddeb0bec4018d142e49df9bb236675b67e852f92a43586f7a7d4d0d7a197a1d4da32714dab4d069ad53214e2c33b3877420a12459738c4c619cbd815fa878bbd104776bb3e1ac7818d5397b04a666ac57f682763ff2df31bc2f846ddc7904f3dce1bda0c4b01f9698e9166f98c84f92640abe3f6317834a42e5c12573b46842c1a6ea8fe6ca9c006dca48a2087e1f983dfb5692771e4a0b15b337ad669b1d08b40862b176bace5331b49a767375b1a8469012aa70a67b55fe71b72478201d0b3ac7269c064c960361e92ee7ba8a42cc6b582bf9b965fb388fa9172ad44c4b073ac23c02080a6bcd106b691ffdf4c7cf71e42f2063fcf196e9bddc5e85be1fe5048eb1b31b460efbb46d76195eef9904c4cba326f2e17ff51fec17dd965aa06dadd4ab07d6966e4a7c38e8afd66dfde56c872bb87516a8f7313c797e4d80e5ad4a5f7afad95c1e0449254adae052e71a3fb98399f93ab30848e0d23252dd45e6fd41bc5fa7303dfb846a8fd713a0032a0b0ae96dfba1bbe41d20abd8099e2cb7fccc329d25bd153029139ef05d090a5093ea557693c0a8d491395b8a23ca844b3887dd5dfc29ac06f4b9be87883a793211b973465e2644c4f5de02b8ab01571401203fc2740423826858cc6da0194c195d27aac4ec4b9d23d506c1501d06440aca3fc180926d75d4a004d3dff21eb4ea1e8c86e6c9627248eff953e1d192d5c8efc006a7e512388ef2ebdb72ee3ad42d719f28e8f994e12ebf4c79f2ffe3abd7408ccd2236a7b89b2606247a732c10c4')

_GEN_REGIONAL_IPS = {
    "BD":  ["103.145.210.140", "103.191.178.178", "103.191.179.228", "103.205.180.12", "103.108.144.50"],
    "IND": ["103.212.144.10", "49.36.128.45", "106.51.72.18", "117.211.89.20"],
    "ME":  ["178.130.120.15", "82.167.12.33", "212.100.220.14"],
    "SG":  ["103.252.112.5", "118.189.15.22", "165.225.112.44"],
    "ID":  ["103.10.66.12", "180.252.88.19", "114.124.200.55"],
    "PK":  ["110.37.224.15", "182.185.120.25"],
    "BR":  ["177.70.100.12", "189.90.170.44", "179.108.80.33"],
    "NA":  ["104.238.160.5", "198.100.144.22"],
    "EU":  ["85.195.232.10", "194.165.16.15"],
    "TH":  ["171.100.200.15", "118.172.100.33"],
    "VN":  ["117.4.100.15", "14.161.50.22"],
}

_GEN_REGION_LANG = {
    "BD": "bn", "IND": "hi", "PK": "ur", "SG": "en", "ID": "id",
    "ME": "ar", "CIS": "ru", "TH": "th", "EU": "en", "US": "en",
    "SAC": "es", "LK": "en", "VN": "vi", "BR": "pt", "NA": "en",
}


_GEN_FALLBACK_HOSTS = {
    "BD":  "loginbp.ppmainecoonghj.com",
    "IND": "loginbp.ggmainpugachev.com",
    "default": "loginbp.ppmainecoonghj.com",
}
_GEN_FALLBACK_OB  = "OB55"
_GEN_FALLBACK_VER = "1.132.21"

def _gen_choose_region(reg, host, access_tok, open_id):
    """MajorLogin এর আগে ChooseRegion call করে — version server region support না থাকলে force করে BD/IND etc."""
    try:
        import struct as _struct

        reg_bytes = reg.encode()
        proto = bytes([0x0A, len(reg_bytes)]) + reg_bytes
        key  = bytes([89, 103, 38, 116, 99, 37, 68, 69, 117, 104, 54, 37, 90, 99, 94, 56])
        iv_b = bytes([54, 111, 121, 90, 68, 114, 50, 50, 69, 51, 121, 99, 104, 106, 77, 37])
        from Crypto.Cipher import AES as _AES
        from Crypto.Util.Padding import pad as _pad
        cipher = _AES.new(key, _AES.MODE_CBC, iv_b)
        payload = cipher.encrypt(_pad(proto, _AES.block_size))
        url = f"https://{host}/ChooseRegion"
        hdrs = {
            "Authorization": f"Bearer {access_tok}",
            "Content-Type": "application/x-www-form-urlencoded",
            "ReleaseVersion": _GEN_FALLBACK_OB,
            "User-Agent": f"UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
            "X-GA": "v1 1",
            "X-GA-SV": str(int(time.time())),
            "X-Unity-Version": "2018.4.12f1",
        }
        r = requests.post(url, data=payload, headers=hdrs, verify=False, timeout=8)
        return r.status_code == 200
    except Exception:
        return False

_FAST_FALLBACK_APP_VER = "1.132.21"
_FAST_FALLBACK_REL_VER = "OB55"
_FAST_FALLBACK_API_BASE = "https://100067.connect.garena.com"
_FAST_API_HEX_KEY = "2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3"
_FAST_XOR_KEYSTREAM = bytes([
    0x30, 0x30, 0x30, 0x32, 0x30, 0x31, 0x37, 0x30, 0x30, 0x30, 0x30, 0x30, 0x32, 0x30, 0x31, 0x37,
    0x30, 0x30, 0x30, 0x30, 0x30, 0x32, 0x30, 0x31, 0x37, 0x30, 0x30, 0x30, 0x30, 0x30, 0x32, 0x30,
])
_FAST_FIELD_22 = bytes.fromhex(
    "4747524501010100620200001052aa0d669c6a368f08338060d2ee0690053af84a41edcd3558556ec10f24f4"
    "6c93ac64ca41a16732c46a2cb071246a79b8929032f9e1b6f4ef331bd53cabf29b09b97349a46e9863c0314e"
    "1a0d80819fef8aabf03876b3d037db354a7ccb5c1bce96411fb3753f6f50e44c69c4ed617fa30efb8ffc0517"
    "ff2f636739be1f304d999cfd6fd48bf69454199794c3dc88f55a4bdbd66534d5a061359cdfd1fb680cd37918"
    "df9fdb3cf7d80067b0a3506c90063cf62b2ccec11e23913a2fd7c4ef091331967bb518a5ad1e551146b90821"
    "be800883abadde39d6c80a5d798611466c748f075481806c5842ce45e6bd4e3368ec08fe2ec41ceb880cd862"
    "49eb71693f79f0bccf9e590c3fae12519fe08c7a1905d0927690109e0df28574bb14847225db1a59230e6662"
    "ed7730e15ff9a6c815cb41b420edeada735a4b03e181037c37c2c850257311df2f07b0a56e759372cbd0268e"
    "3f13a292ee4373e38ab5096e0342a5e0d7fec6da2bbc265d74baadd2b24ee4f74862f82c21d6694bac53f8ce"
    "80312a30068a6276a641c19b11d0305c6fe2f531ac7de578b29f543697f5c73663e6f23aa15277b6122dcd4d"
    "4171e38f9ac0b173f39c58416a16c5c1f4a35acd065ce78f449cf538a249339e763272d458e4ed86c976591a"
    "9c066b3a37111e44091eb6b5a795249f3e5145db022a6055f2cc675936391312f688f89627845df222a91156"
    "555225be36f9714a0ba50246d0f003bda3c9c1292ab73b4f79635ddd023218eda93a302d79e023404c143965"
    "44a930b98ed54771aca7fec10d095587685b473e81a9619764fad9256529dcd6e911f4f4629612287d4ee3ec"
    "5389f6ec4ec020b0e2aac017232a9197be9e46239ce690fe5d4872b2e98e651510c971667f3aca8b59f3e9d5"
    "0e43"
)
_FAST_COOKIE = (
    "datadome=y23Z3X17pgkMHEt5zY8dqxC6BIf7WJMgC0RXNbqifHT7t9zajKe_hegFb1Ie9_7Jix"
    "Xpz7FRGVodOn~mWPk_NrqIIhUOXDYqKOahzoRQcyEy77GWEMcdA9_MqPJeM5qv"
)
_FAST_REGION_CFG = {
    "BD": {
        "lang": "bn",
        "app_ver": "1.132.21",
        "major_base": "https://loginbp.ppmainecoonghj.com",
        "ips": [(42, 0), (59, 152), (103, 108), (103, 230), (118, 179), (27, 147)],
    },
    "IND": {
        "lang": "hi",
        "app_ver": "1.134.21",
        "major_base": "https://loginbp.ggmainpugachev.com",
        "ips": [(27, 56), (27, 61), (49, 36), (106, 200), (157, 48), (223, 178)],
    },
}


_J_BASE_NAME    = "RootX_"
_J_NAME_LEN     = 12
_J_PASSWORD_PFX = "RootX_"
_J_REGIONS      = {"1": ("BD", "bn"), "2": ("IND", "hi"), "BD": ("BD", "bn"), "IND": ("IND", "hi")}
_J_API_BASE     = "https://100067.connect.garena.com"
_J_MAJOR_BASE   = "https://loginbp.ppmainecoonghj.com"
_J_CLIENT_BASE  = "https://clientbp.ppmainecoonghj.com"
_J_API_KEY      = "2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3"
_J_DEF_AES_KEY  = bytes([89,103,38,116,99,37,68,69,117,104,54,37,90,99,94,56])
_J_DEF_AES_IV   = bytes([54,111,121,90,68,114,50,50,69,51,121,99,104,106,77,37])

_J_REG_HEADERS = {
    "Connection": "Keep-Alive",
    "Accept": "application/json",
    "Accept-Encoding": "gzip",
    "Content-Type": "application/json; charset=utf-8",
    "Host": "100067.connect.garena.com",
}

_J_COOKIE_POOL = [
    "datadome=y23Z3X17pgkMHEt5zY8dqxC6BIf7WJMgC0RXNbqifHT7t9zajKe_hegFb1Ie9_7JixXpz7FRGVodOn~mWPk_NrqIIhUOXDYqKOahzoRQcyEy77GWEMcdA9_MqPJeM5qv",
    "datadome=oYpIhVco_RFvLHe_T9KFd5wuY0gcQuNfrlt4rHJY5QOkwv4TGt8gPMK32MbHuBdzJyfXnXlfzNZT_2tHr2kys8AMYT2~T71QP1S78_7Pdx4JLOXdSrflPT6cOX2vsyJh",
    "datadome=xJ8LmPnQvRtYbKc2dWfGhS4eZa9iUjM3oXpN6qT1vR7yL5kC8mB0nD4fH2gE6aJ",
]

_J_MAJOR_HEADERS = {
    "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
    "Accept-Encoding": "deflate, gzip",
    "X-GA-SV": "1789535859",
    "Authorization": "Bearer",
    "X-GA": "v1 1",
    "ReleaseVersion": "OB55",
    "Content-Type": "application/x-www-form-urlencoded",
    "X-Unity-Version": "2018.4.12f1",
}

_J_FIELD_22 = bytes.fromhex(
    "4747524501010100620200001052aa0d669c6a368f08338060d2ee0690053af84a41edcd3558556ec10f24f4"
    "6c93ac64ca41a16732c46a2cb071246a79b8929032f9e1b6f4ef331bd53cabf29b09b97349a46e9863c0314e"
    "1a0d80819fef8aabf03876b3d037db354a7ccb5c1bce96411fb3753f6f50e44c69c4ed617fa30efb8ffc0517"
    "ff2f636739be1f304d999cfd6fd48bf69454199794c3dc88f55a4bdbd66534d5a061359cdfd1fb680cd37918"
    "df9fdb3cf7d80067b0a3506c90063cf62b2ccec11e23913a2fd7c4ef091331967bb518a5ad1e551146b90821"
    "be800883abadde39d6c80a5d798611466c748f075481806c5842ce45e6bd4e3368ec08fe2ec41ceb880cd862"
    "49eb71693f79f0bccf9e590c3fae12519fe08c7a1905d0927690109e0df28574bb14847225db1a59230e6662"
    "ed7730e15ff9a6c815cb41b420edeada735a4b03e181037c37c2c850257311df2f07b0a56e759372cbd0268e"
    "3f13a292ee4373e38ab5096e0342a5e0d7fec6da2bbc265d74baadd2b24ee4f74862f82c21d6694bac53f8ce"
    "80312a30068a6276a641c19b11d0305c6fe2f531ac7de578b29f543697f5c73663e6f23aa15277b6122dcd4d"
    "4171e38f9ac0b173f39c58416a16c5c1f4a35acd065ce78f449cf538a249339e763272d458e4ed86c976591a"
    "9c066b3a37111e44091eb6b5a795249f3e5145db022a6055f2cc675936391312f688f89627845df222a91156"
    "555225be36f9714a0ba50246d0f003bda3c9c1292ab73b4f79635ddd023218eda93a302d79e023404c143965"
    "44a930b98ed54771aca7fec10d095587685b473e81a9619764fad9256529dcd6e911f4f4629612287d4ee3ec"
    "5389f6ec4ec020b0e2aac017232a9197be9e46239ce690fe5d4872b2e98e651510c971667f3aca8b59f3e9d5"
    "0e43"
)

_J_XOR_KS = bytes([
    0x30,0x30,0x30,0x32,0x30,0x31,0x37,0x30,
    0x30,0x30,0x30,0x30,0x32,0x30,0x31,0x37,
    0x30,0x30,0x30,0x30,0x30,0x32,0x30,0x31,
    0x37,0x30,0x30,0x30,0x30,0x30,0x32,0x30
])

_J_DEVICES = [
    "SM-S918B", "SM-S908B", "SM-S928B", "SM-S921B", "SM-S911B",
    "OnePlus 11", "OnePlus 10 Pro", "Pixel 7 Pro", "Pixel 7", "iQOO 11"
]
_J_LANGS = ["en", "hi", "bn"]
_J_SUP_MAP = {
    "0": "⁰", "1": "¹", "2": "²", "3": "³", "4": "⁴",
    "5": "⁵", "6": "⁶", "7": "⁷", "8": "⁸", "9": "⁹"
}

_j_session_pool = []
_j_pool_lock = threading.Lock()


def _j_make_session():
    s = requests.Session()
    s.verify = False
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry
    retry = Retry(total=0, connect=0, read=0, redirect=0, status=0,
                  backoff_factor=0.0, status_forcelist=[],
                  allowed_methods=None, raise_on_status=False)
    adapter = HTTPAdapter(max_retries=retry, pool_connections=20, pool_maxsize=40, pool_block=False)
    s.mount('https://', adapter)
    s.mount('http://', adapter)
    s.headers.update({"Connection": "Keep-Alive", "Accept-Encoding": "gzip, deflate"})
    return s


def _j_get_session():
    with _j_pool_lock:
        if _j_session_pool:
            return _j_session_pool.pop()
    return _j_make_session()


def _j_release_session(s):
    if s is None:
        return
    with _j_pool_lock:
        if len(_j_session_pool) < 20:
            _j_session_pool.append(s)
            return
    try:
        s.close()
    except Exception:
        pass


def _j_make_name() -> str:
    need = max(1, _J_NAME_LEN - len(_J_BASE_NAME))
    digits = ''.join(random.choices(string.digits, k=need))
    return _J_BASE_NAME + ''.join(_J_SUP_MAP[d] for d in digits)


def _j_sign(payload: str) -> str:
    return hmac.new(_J_API_KEY.encode(), payload.encode(), hashlib.sha256).hexdigest()


def _j_encrypt(plain_hex: str, key=None, iv=None) -> bytes:
    plain = bytes.fromhex(plain_hex)
    if key is None: key = _J_DEF_AES_KEY
    if iv  is None: iv  = _J_DEF_AES_IV
    return AES.new(key, AES.MODE_CBC, iv).encrypt(pad(plain, AES.block_size))


def _j_gen_password() -> str:
    return _J_PASSWORD_PFX + ''.join(random.choices(string.ascii_letters + string.digits, k=8))


def _j_ua() -> str:
    return (f"GarenaMSDK/4.0.44({random.choice(_J_DEVICES)} ;Android "
            f"{random.choice(['11','12','13','14'])};{random.choice(_J_LANGS)};IND;"
            f"app 2.127.1 2019118047;)")


def _j_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            b |= 0x80
        out.append(b)
        if not n:
            break
    return bytes(out)


def _j_field(fn: int, v) -> bytes:
    if isinstance(v, int):
        return _j_varint((fn << 3) | 0) + _j_varint(v)
    if isinstance(v, (str, bytes)):
        ev = v.encode('utf-8') if isinstance(v, str) else v
        return _j_varint((fn << 3) | 2) + _j_varint(len(ev)) + ev
    return b''


def _j_build(d: dict) -> bytes:
    return b''.join(_j_field(k, v) for k, v in d.items())


def _j_decode_varint(data: bytes, offset: int):
    result = 0
    shift = 0
    while offset < len(data):
        b = data[offset]
        offset += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, offset
        shift += 7
        if shift > 64:
            return None, offset
    return None, offset


def _j_decode_pb(data: bytes) -> dict:
    result = {}
    offset = 0
    while offset < len(data):
        tag, offset = _j_decode_varint(data, offset)
        if tag is None:
            break
        wt = tag & 7
        fn = str(tag >> 3)
        if wt == 0:
            v, offset = _j_decode_varint(data, offset)
            result[fn] = {"type": "int", "data": v}
        elif wt == 2:
            ln, offset = _j_decode_varint(data, offset)
            if ln is None or offset + ln > len(data):
                break
            vb = data[offset:offset+ln]
            offset += ln
            try:
                result[fn] = {"type": "str", "data": vb.decode('utf-8')}
            except Exception:
                result[fn] = {"type": "bytes", "data": vb}
        else:
            break
    return result


def _j_field14(open_id: str) -> bytes:
    ob = open_id.encode('utf-8')
    return bytes([ob[i] ^ _J_XOR_KS[i % 32] for i in range(len(ob))])


def _j_major_login_proto(open_id, access_token, lang, region):
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    model = random.choice(_J_DEVICES)
    android_ver = random.choice(["11", "12", "13", "14"])
    api_level = 30 + int(android_ver) - 11
    rand_ip = f"{random.randint(27,223)}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}"
    rand_ad = f"Google|{uuid.uuid4()}"
    reg = str(region or "BD").upper()
    if reg == "IND":
        client_ver = "1.134.21"
        os_str = f"Android OS {android_ver} / API-{api_level}"
        region_field = "IND"
    else:
        client_ver = "1.132.21"
        os_str = f"Android OS {android_ver} / API-{api_level} (SP1A.210812.016.C2)"
        region_field = "BD"

    fields = {
        3: now, 4: "free fire", 5: 1,
        7: client_ver, 8: os_str, 9: "Handheld",
        10: "WIFI", 11: "WIFI", 12: 1610, 13: 720, 14: "272",
        15: "ARM64 FP ASIMD AES | 5606 | 8",
        16: 7659, 17: "Adreno (TM) 610",
        18: "OpenGL ES 3.2 V@0615.98 (GIT@0c393b63cf, I94e2bd5684, 1746191168) (Date:05/02/25)",
        19: rand_ad, 20: rand_ip, 21: lang,
        22: open_id, 23: "4", 24: "Handheld", 25: model,
        26: region_field, 29: access_token, 30: 1,
        41: "WIFI", 42: "WIFI",
        57: "7428b253defc164018c604a1ebbfebdf",
        60: 105308, 61: 71075, 62: 2425, 64: 71203,
        65: 105308, 66: 71203, 67: 105308,
        73: 2, 74: "/data/app/~~vedwAbbHwtiShSYZg7WYSg==/com.dts.freefireth-wUl0d9zHDdl9ByuesHW2xQ==/lib/arm64",
        76: 1,
        77: "b8e0cd5e295eee42f5860d3c86e483dd|/data/app/~~vedwAbbHwtiShSYZg7WYSg==/com.dts.freefireth-wUl0d9zHDdl9ByuesHW2xQ==/base.apk",
        78: 3, 79: 2, 81: "64", 83: "2019121229", 85: 3,
        86: "OpenGLES2", 87: 4095, 88: 4, 92: 10123,
        93: "android",
        94: "KqsHT/JBfwCTDMrgzKaDGNvGCbzfv1uZ2UygUeRU+Tgdrz78N42mIyaTLaKXIJ2Wx1WsVrUvLhxBcq2OO0dMoVwxYeruFFxb/8ByahXQZzVgE5Vq",
        95: 111207,
        96: '{"cur_rate":[60,90,120],"support_etc2":false}',
        97: 1, 99: "4", 100: "4",
        104: 49863, 105: 1,
        106: "https://dl-bs.ggpolarbear.com/live/ABHotUpdates/|https://core-bs.ggpolarbear.com/live/ABHotUpdates/|ac2c27398b1d5d95a4b6b6e04fa94066",
        107: "1.7808b26c4b1c200c",
    }
    return _j_encrypt(_j_build(fields).hex())


def _j_extract_key_iv(resp_bytes: bytes, offset: int = 0):
    try:
        buf = resp_bytes[offset:]
        pos = 0
        raw_fields = {}
        while pos < len(buf):
            tag, pos = _j_decode_varint(buf, pos)
            if tag is None:
                break
            fn, wt = tag >> 3, tag & 7
            if wt == 0:
                _, pos = _j_decode_varint(buf, pos)
            elif wt == 2:
                ln, pos = _j_decode_varint(buf, pos)
                if ln is None or pos + ln > len(buf):
                    break
                raw_fields[fn] = buf[pos:pos+ln]
                pos += ln
            elif wt == 1:
                pos += 8
            elif wt == 5:
                pos += 4
            else:
                break
        for kf, vf in ((22, 23), (24, 25), (6, 7)):
            k = raw_fields.get(kf)
            v = raw_fields.get(vf)
            if (isinstance(k, (bytes, bytearray)) and len(k) == 16 and
                isinstance(v, (bytes, bytearray)) and len(v) == 16):
                return bytes(k), bytes(v)
    except Exception:
        pass
    return _J_DEF_AES_KEY, _J_DEF_AES_IV


_GEN_SESSION_ACCS: List[dict] = []

def _j_save_account(acc: dict):
    _GEN_SESSION_ACCS.append({'uid': str(acc['uid']), 'password': str(acc['password'])})
    uid_s = str(acc["uid"]).strip()
    pwd_s = str(acc["password"]).strip()
    with _FILE_WRITE_LOCK:

        data = []
        if os.path.exists(ACCOUNTS_FILE):
            try:
                with open(ACCOUNTS_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if not isinstance(data, list):
                    data = []
            except Exception:
                data = []
        if not any(str(x.get("uid")) == uid_s for x in data):
            data.append(acc)
            tmp = ACCOUNTS_FILE + ".tmp"
            try:
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2, ensure_ascii=False)
                os.replace(tmp, ACCOUNTS_FILE)
            except Exception:
                pass


        existing_txt = set()
        if os.path.exists(ACCOUNTS_TXT_FILE):
            try:
                with open(ACCOUNTS_TXT_FILE, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if line and not line.startswith("#"):
                            existing_txt.add(line.replace("|", ":").replace(",", ":").split(":")[0].split()[0].strip())
            except Exception:
                pass
        if uid_s not in existing_txt:
            try:
                with open(ACCOUNTS_TXT_FILE, "a", encoding="utf-8") as f:
                    f.write(f"{uid_s}:{pwd_s}\n")
            except Exception:
                pass


def _j_register_one(region: str, lang: str):
    import re
    session = None
    try:
        name = _j_make_name()
        session = _j_get_session()
        cookie = random.choice(_J_COOKIE_POOL)
        password = _j_gen_password()
        user_agent = _j_ua()


        reg_payload = '{"app_id":100067,"client_type":2,"password":"%s","source":2}' % password
        h = dict(_J_REG_HEADERS)
        h["User-Agent"] = user_agent
        h["Cookie"] = cookie
        h["Authorization"] = f"Signature {_j_sign(reg_payload)}"
        r = session.post(f"{_J_API_BASE}/api/v2/oauth/guest:register",
                         headers=h, data=reg_payload, timeout=15, verify=False)
        if r.status_code == 429:
            time.sleep(1.0)
            return None
        if r.status_code != 200:
            return None
        j = r.json()
        if j.get("code") != 0:
            return None
        uid = j["data"]["uid"]


        hx = "0123456789abcdef"
        device_id = (
            "02-" + "".join(random.choice(hx) for _ in range(8)) + "-" +
            "".join(random.choice(hx) for _ in range(4)) + "-" +
            "".join(random.choice(hx) for _ in range(4)) + "-" +
            "".join(random.choice(hx) for _ in range(4)) + "-" +
            "".join(random.choice(hx) for _ in range(12))
        )
        tok_payload = (
            '{"client_id":100067,"client_secret":"%s","client_type":2,'
            '"device_id":"%s","password":"%s","response_type":"token","uid":%s}'
        ) % (_J_API_KEY, device_id, password, uid)
        th = dict(h)
        th["Authorization"] = f"Signature {_j_sign(tok_payload)}"
        th["Cookie"] = random.choice(_J_COOKIE_POOL)
        r = session.post(f"{_J_API_BASE}/api/v2/oauth/guest/token:grant",
                         headers=th, data=tok_payload, timeout=15, verify=False)
        if r.status_code != 200:
            return None
        j = r.json()
        if j.get("code") != 0:
            return None
        access_token = j["data"]["access_token"]
        open_id = j["data"]["open_id"]


        proto = _j_build({
            1: name, 2: access_token, 3: open_id,
            5: 102000007, 6: 4, 7: 1, 13: 1,
            14: _j_field14(open_id), 15: lang, 16: 1, 22: _J_FIELD_22,
        })
        enc_major = _j_encrypt(proto.hex())
        mh = dict(_J_MAJOR_HEADERS)
        mh["Host"] = "loginbp.ppmainecoonghj.com"
        mh["User-Agent"] = _j_ua()
        mh["Content-Type"] = "application/octet-stream"
        mh["Authorization"] = f"Bearer {access_token}"
        r = session.post(f"{_J_MAJOR_BASE}/MajorRegister",
                         headers=mh, data=enc_major, timeout=15, verify=False)
        if r.status_code != 200:
            return None


        enc_login = _j_major_login_proto(open_id, access_token, lang, region)
        r = session.post(f"{_J_MAJOR_BASE}/MajorLogin",
                         headers=mh, data=enc_login, timeout=15, verify=False)
        if r.status_code != 200 or not r.content or len(r.content) < 20:
            return None
        body = r.content

        best = None
        best_score = -1
        best_off = 0
        for off in [0, 64, 48, 32, 80, 16, 128, 8]:
            if off >= len(body):
                continue
            cand = _j_decode_pb(body[off:])
            if not cand:
                continue
            score = len(cand) + (100 if "8" in cand else 0) + (50 if "10" in cand else 0)
            if score > best_score:
                best, best_score, best_off = cand, score, off
            if "8" in cand and "10" in cand:
                break
        if not best:
            return None

        jwt_val = best.get("8", {}).get("data") if "8" in best else None
        if isinstance(jwt_val, bytes):
            jwt_val = jwt_val.decode("utf-8", errors="ignore")
        if not jwt_val:
            m = re.search(rb"eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+", body)
            if m:
                jwt_val = m.group(0).decode("utf-8", errors="ignore")
        if not jwt_val:
            return None

        acc_id_v = best.get("1", {}).get("data") if "1" in best else None
        server_url_v = best.get("10", {}).get("data") if "10" in best else None
        server_time_v = best.get("21", {}).get("data") if "21" in best else None
        if isinstance(server_url_v, bytes):
            server_url_v = server_url_v.decode("utf-8", errors="ignore")
        if not acc_id_v:
            try:
                pb = jwt_val.split(".")[1]
                dj = json.loads(base64.urlsafe_b64decode(pb + "=" * (-len(pb) % 4)))
                acc_id_v = dj.get("account_id") or dj.get("external_id") or dj.get("uid")
            except Exception:
                pass
        if not acc_id_v:
            return None

        ak, iv = _j_extract_key_iv(body, best_off)
        surl = str(server_url_v) if server_url_v else _J_CLIENT_BASE
        if not surl.startswith(("http://", "https://")):
            surl = "https://" + surl
        surl = surl.rstrip("/")


        level, exp, likes = 2, 48, 0
        func_addrs = "202.81.106.94:39699"
        info_addrs = "202.81.106.13:39801"
        try:
            ld_proto = _j_major_login_proto(open_id, access_token, lang, region)
            ld_headers = dict(mh)
            ld_headers["Host"] = surl.replace("https://", "").replace("http://", "").split("/")[0]
            ld_headers["Authorization"] = f"Bearer {jwt_val}"
            r2 = session.post(f"{surl}/GetLoginData",
                              headers=ld_headers, data=ld_proto, timeout=12, verify=False)
            if r2.status_code == 200 and r2.content and len(r2.content) > 10:
                for off in [0, 64, 48, 32, 80, 16]:
                    if off >= len(r2.content):
                        continue
                    ld = _j_decode_pb(r2.content[off:])
                    if ld and len(ld) >= 3:
                        def _gf(k, d=None):
                            v = ld.get(str(k))
                            return v["data"] if isinstance(v, dict) and "data" in v else d
                        lv = _gf(6); ex = _gf(7); lk = _gf(8)
                        fa = _gf(14); ia = _gf(32)
                        if lv: level = int(lv)
                        if ex: exp = int(ex)
                        if lk: likes = int(lk)
                        if fa: func_addrs = str(fa)
                        if ia: info_addrs = str(ia)
                        break
        except Exception:
            pass

        return {
            "uid": int(uid),
            "password": password,
            "account_id": str(acc_id_v),
            "name": name,
            "region": region,
            "jwt_token": jwt_val,
            "server_url": surl,
            "functional_addrs": func_addrs,
            "informational_addrs": info_addrs,
            "access_token": access_token,
            "aes_ak": ak.hex() if isinstance(ak, (bytes, bytearray)) else "",
            "iv_i": iv.hex() if isinstance(iv, (bytes, bytearray)) else "",
            "server_time": int(server_time_v) if (server_time_v and str(server_time_v).isdigit()) else int(time.time()),
            "level": level,
            "exp": exp,
            "likes": likes,
            "date_created": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    except Exception:
        return None
    finally:
        _j_release_session(session)

async def _live_dashboard_loop(region: str, total_bots: int, clan_id: str):
    W = 42
    border_colors = ["\033[1;93m", "\033[1;96m"]
    tick = 0
    sys.stdout.write("\033[2J\033[H\033[?25l")
    sys.stdout.flush()

    def _row(bc: str, vis: str, col: str):
        v = vis[:W - 1]
        pad = max(0, W - 1 - len(v))
        return f"{bc}┃\033[0m {col}{' ' * pad}{bc}┃\033[0m"

    def _sep(bc: str):
        return f"{bc}┣{'━' * W}┫\033[0m"

    try:
        while True:
            bc = border_colors[tick % len(border_colors)]
            online, groups, started, completed = bot_state.get_dashboard_stats()
            elapsed = int(time.time() - getattr(bot_state, "started_at", time.time()))
            hh, rem = divmod(elapsed, 3600)
            mm, ss = divmod(rem, 60)
            uptime_str = f"{hh:02d}:{mm:02d}:{ss:02d}"
            clan_txt = (clan_id if clan_id else "SKIPPED")[:28]
            ev_s = (bot_state.last_event or "Running...")[:32]

            lines = [
                "\033[2J\033[H",
                f"{bc}┏{'━' * W}┓\033[0m",
                _row(bc, "  "+ADMIN_NAME[:30], "\033[1;97m  "+ADMIN_NAME[:30]+"\033[0m"),
                _row(bc, f"  Region: {region:<4}   |   Up: {uptime_str}", f"  \033[90mRegion:\033[96m {region:<4}   \033[90m|   \033[90mUp:\033[97m {uptime_str}\033[0m"),
                _row(bc, f"  Guild : {clan_txt}", f"  \033[90mGuild :\033[93m {clan_txt}\033[0m"),
                _sep(bc),
                _row(bc, "  LIVE SUMMARY", "\033[1;93m  LIVE SUMMARY\033[0m"),
                _row(bc, f"   Online Bots    :  {online} / {total_bots}", f"   \033[97mOnline Bots    :  \033[1;92m{online} \033[90m/ \033[97m{total_bots}\033[0m"),
                _row(bc, f"   Groups Created :  {groups}", f"   \033[97mGroups Created :  \033[1;96m{groups}\033[0m"),
                _row(bc, f"   Match Started  :  {started}" + (f" / {MAX_TOTAL_MATCHES}" if MAX_TOTAL_MATCHES > 0 else " / ∞"), f"   \033[97mMatch Started  :  \033[1;93m{started} \033[90m/ \033[97m" + (str(MAX_TOTAL_MATCHES) if MAX_TOTAL_MATCHES > 0 else "∞") + "\033[0m"),
                _row(bc, f"   Match Complete :  {completed}", f"   \033[97mMatch Complete :  \033[1;95m{completed}\033[0m"),
                _row(bc, f"   Total Glory    :  {GLORY_COUNT}", f"   \033[97mTotal Glory    :  \033[1;92m{GLORY_COUNT}\033[0m"),
                _row(bc, f"   Full Reconnect :  {bot_state.reconnect_cycles}", f"   \033[97mFull Reconnect :  \033[1;94m{bot_state.reconnect_cycles}\033[0m"),
                _sep(bc),
                _row(bc, "  SQUAD ACTIVITY", "\033[1;96m  SQUAD ACTIVITY\033[0m"),
            ]

            active_squads = [
                (gid, ts) for gid, ts in sorted(_team_states.items())
                if not (gid == "default" and len(_team_states) > 1)
            ]
            if not active_squads:
                lines.append(_row(bc, "   Waiting for squads...", "\033[90m   Waiting for squads...\033[0m"))
            else:
                for gid, ts in active_squads:
                    pn = len(ts.get("peers", {}))
                    mn = len(ts.get("members", set()))
                    fn = int(ts.get("failed_squad_attempts", 0))
                    searching = bool(ts.get("searching"))
                    in_match_n = sum(
                        1 for puid in ts.get("peers", {}).keys()
                        if "IN_MATCH" in str((bot_state.accounts.get(puid) or {}).get("status", "")).upper()
                    )
                    if MAX_TOTAL_MATCHES > 0 and started >= MAX_TOTAL_MATCHES:
                        act = "Limit Reached! Waiting..."
                        ac = "\033[92m"
                    elif pn == 0:
                        act = "Offline / Reconnecting..."
                        ac = "\033[91m"
                    elif pn < TEAM_BOTS:
                        act = f"Bots Connecting ({pn}/{TEAM_BOTS})"
                        ac = "\033[93m"
                    elif mn < TEAM_SIZE:
                        act = f"Making Group ({mn}/{TEAM_SIZE})"
                        ac = "\033[96m"
                    elif searching:
                        act = "Searching BR Match..."
                        ac = "\033[95m"
                    elif in_match_n > 0:
                        act = f"Playing Match ({in_match_n}/{TEAM_BOTS})"
                        ac = "\033[92m"
                    else:
                        act = "Group Ready, Starting..."
                        ac = "\033[92m"

                    gid_s = gid.upper()[:32]
                    act_s = act[:31]
                    lines.append(_row(bc, f"   [{gid_s}]", f"   \033[1;97m[{gid_s}]\033[0m"))
                    lines.append(_row(bc, f"    On:{pn}/{TEAM_BOTS}  Grp:{mn}/{TEAM_SIZE}  Fail:{fn}/{MAX_SQUAD_FAILS_RECONNECT}", f"    \033[90mOn:\033[97m{pn}/{TEAM_BOTS}  \033[90mGrp:\033[96m{mn}/{TEAM_SIZE}  \033[90mFail:\033[93m{fn}/{MAX_SQUAD_FAILS_RECONNECT}\033[0m"))
                    lines.append(_row(bc, f"    Now: {act_s}", f"    \033[90mNow: {ac}{act_s}\033[0m"))

            lines.append(_sep(bc))
            lines.append(_row(bc, "  BOTS LIVE STATUS", "\033[1;95m  BOTS LIVE STATUS\033[0m"))
            if not bot_state.accounts:
                lines.append(_row(bc, "   Logging in accounts...", "\033[90m   Logging in accounts...\033[0m"))
            else:
                for idx_b, (buid, info) in enumerate(list(bot_state.accounts.items())[:12], 1):
                    lv = int(info.get("level") or 1)
                    st = str(info.get("status") or "OFFLINE").upper()
                    if "IN_TEAM" in st:
                        st_s = "IN_TEAM"
                    elif "JOINING" in st:
                        st_s = "JOINING"
                    else:
                        st_s = st[:10]
                    if "IN_MATCH" in st:
                        sc = "\033[92m"
                    elif "SEARCH" in st:
                        sc = "\033[95m"
                    elif "TEAM" in st or "ONLINE" in st:
                        sc = "\033[96m"
                    elif "OFFLINE" in st or "ERROR" in st:
                        sc = "\033[91m"
                    else:
                        sc = "\033[93m"
                    b_id = str(buid)[-10:]
                    b_v = f"  {idx_b:>2}. {b_id:<10}  Lv{lv:<2}  {st_s:<10}"
                    b_c = f"  \033[90m{idx_b:>2}.\033[97m {b_id:<10}  \033[93mLv{lv:<2}  {sc}{st_s:<10}\033[0m"
                    lines.append(_row(bc, b_v, b_c))

            lines.append(_sep(bc))
            lines.append(_row(bc, f"  Last: {ev_s}", f"  \033[90mLast: \033[97m{ev_s}\033[0m"))
            lines.append(_row(bc, "  Live Sync: 3s   |   Logs: Hidden", "\033[90m  Live Sync: \033[92m3s   \033[90m|   Logs: \033[96mHidden\033[0m"))
            lines.append(f"{bc}┗{'━' * W}┛\033[0m")

            sys.stdout.write("\n".join(lines) + "\n")
            sys.stdout.flush()
            tick += 1
            await asyncio.sleep(3.0)
    except asyncio.CancelledError:
        sys.stdout.write("\033[?25h\033[0m\n")
        sys.stdout.flush()
        raise

_GEN_BOX_DRAWN = False


def _render_gen_box(region: str, done: int, total: int, status: str, uid_list: list) -> None:
    """Render a live progress box for account generation."""
    global _GEN_BOX_DRAWN
    W = 50
    bar_len = 30
    filled = int(bar_len * done / total) if total > 0 else 0
    bar = "█" * filled + "░" * (bar_len - filled)
    pct = int(100 * done / total) if total > 0 else 0
    lines = [
        f"╔{'═' * (W - 2)}╗",
        f"║  🔧 RootX Registrar — {region:<4}{'':>{W - 31}}║",
        f"║  Progress : [{bar}] {pct:3d}%{'':>{W - 44}}║",
        f"║  Created  : {done}/{total} (2 Threads){'':>{W - 30}}║",
        f"║  Status   : {status[:W - 15]:<{W - 15}}║",
    ]
    if uid_list:
        for uid in uid_list[-4:]:
            entry = f"  ✔ UID: {uid}"
            lines.append(f"║{entry:<{W - 2}}║")
    lines.append(f"╚{'═' * (W - 2)}╝")
    if _GEN_BOX_DRAWN:
        move_up = len(lines) + 1
        out = f"\033[{move_up}A\033[J" + "\n".join(lines) + "\n"
    else:
        out = "\n" + "\n".join(lines) + "\n"
        _GEN_BOX_DRAWN = True
    sys.stdout.write(out)
    sys.stdout.flush()


async def auto_generate_accounts(count=4, region="BD"):
    global _UI_DASHBOARD_ACTIVE, _GEN_BOX_DRAWN
    from concurrent.futures import ThreadPoolExecutor


    count = min(max(int(count or 0), 0), 4)
    if count == 0:
        return 0

    reg, lang = _J_REGIONS.get(str(region or "BD").upper(), ("BD", "bn"))
    prev_ui = _UI_DASHBOARD_ACTIVE
    _UI_DASHBOARD_ACTIVE = True
    _GEN_BOX_DRAWN = False
    created_list = []
    loop = asyncio.get_running_loop()
    executor = ThreadPoolExecutor(max_workers=2)

    try:
        _render_gen_box(reg, 0, count, f"Starting 2 Threads ({reg})...", created_list)
        saved = 0
        in_progress = 0
        attempt = 0
        state_lock = asyncio.Lock()

        async def _worker(worker_id: int):
            nonlocal saved, in_progress, attempt
            empty = 0
            while True:
                async with state_lock:
                    if saved + in_progress >= count:
                        return
                    in_progress += 1
                    attempt += 1
                    cur_try = attempt
                    _render_gen_box(reg, saved, count, f"T{worker_id}: Creating {reg} #{cur_try}...", created_list)

                try:
                    acc = await loop.run_in_executor(executor, _j_register_one, reg, lang)
                except Exception:
                    acc = None

                async with state_lock:
                    if acc and saved < count:
                        _j_save_account(acc)
                        created_list.append(str(acc["uid"]))
                        saved += 1
                        empty = 0
                        _render_gen_box(reg, saved, count, f"Saved {saved}/{count} ({acc['name']})", created_list)
                    elif not acc:
                        empty += 1
                        _render_gen_box(reg, saved, count, f"T{worker_id}: Retrying ({empty})...", created_list)
                    in_progress -= 1

                if not acc:
                    if empty > 20:
                        await asyncio.sleep(0.5)
                    elif empty > 5:
                        await asyncio.sleep(0.15)
                    else:
                        await asyncio.sleep(0.05)

        await asyncio.gather(_worker(1), _worker(2))
        return saved
    except asyncio.CancelledError:
        raise
    finally:
        executor.shutdown(wait=False)
        _UI_DASHBOARD_ACTIVE = prev_ui
_FILE_WRITE_LOCK = threading.Lock()
_IS_LOW_CORE_ENV = (os.cpu_count() or 2) <= 2 or os.path.exists('/data/data/com.termux')

def _atomic_write_json_sync(path: str, payload_str: str) -> None:
    with _FILE_WRITE_LOCK:
        try:
            tmp = path + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                f.write(payload_str)
            os.replace(tmp, path)
        except Exception:
            pass

def _bg_write_json(path: str, data: Any, indent=None, default=None) -> None:
    try:
        if indent is not None:
            s = json.dumps(data, indent=indent, default=default)
        else:
            s = json.dumps(data, separators=(',', ':'), default=default)
        threading.Thread(target=_atomic_write_json_sync, args=(path, s), daemon=True).start()
    except Exception:
        pass

def _load_glory() -> int:
    try:
        with open(GLORY_FILE, 'r', encoding='utf-8') as f:
            return int(json.load(f).get('glory', 0))
    except Exception:
        return 0

def _save_glory(n: int) -> None:
    _bg_write_json(GLORY_FILE, {'glory': n, 'updated_at': datetime.now().isoformat()})
GLORY_COUNT = _load_glory()
_glory_lock = asyncio.Lock()

async def add_glory(n: int=1) -> int:
    global GLORY_COUNT
    async with _glory_lock:
        GLORY_COUNT = GLORY_COUNT + n
        _save_glory(GLORY_COUNT)
        total = GLORY_COUNT
    print_success(f'GLORY +{n} => TOTAL: {total}')
    return total
_DEVICES_MEMORY_CACHE: Dict[str, dict] = {}
_DEVICES_CACHE_LOADED = False

def _load_devices_cache_once():
    global _DEVICES_MEMORY_CACHE, _DEVICES_CACHE_LOADED
    if _DEVICES_CACHE_LOADED:
        return
    if os.path.exists(DEVICES_FILE):
        try:
            with open(DEVICES_FILE, 'r', encoding='utf-8') as f:
                d = json.load(f)
                if isinstance(d, dict):
                    _DEVICES_MEMORY_CACHE = d
        except Exception:
            _DEVICES_MEMORY_CACHE = {}
    _DEVICES_CACHE_LOADED = True

def get_device_for_account(account_identifier):
    _load_devices_cache_once()
    key = str(account_identifier)
    if key in _DEVICES_MEMORY_CACHE and isinstance(_DEVICES_MEMORY_CACHE[key], dict):
        return _DEVICES_MEMORY_CACHE[key]
    dev_list = [('Samsung', 'SM-E135F', 'Mali-G52', 'Android OS 14 / API-34', 1672, 750, '338', 3702, 'ARMv7 VFPv3 NEON | 2002 | 8'), ('Samsung', 'SM-G998B', 'Adreno (TM) 660', 'Android OS 12 / API-31', 2400, 1080, '400', 5602, 'ARM64 FP ASIMD AES | 2840 | 8'), ('Xiaomi', '2201122G', 'Adreno (TM) 730', 'Android OS 13 / API-33', 2400, 1080, '400', 6144, 'ARM64 FP ASIMD AES | 3000 | 8'), ('Realme', 'RMX3700', 'Mali-G710', 'Android OS 14 / API-34', 2412, 1080, '394', 5800, 'ARM64 FP ASIMD AES | 2850 | 8'), ('OnePlus', 'CPH2451', 'Adreno (TM) 740', 'Android OS 13 / API-33', 2340, 1080, '410', 6400, 'ARM64 FP ASIMD AES | 3100 | 8'), ('Vivo', 'V2203', 'Mali-G710', 'Android OS 12 / API-31', 2376, 1080, '398', 5500, 'ARM64 FP ASIMD AES | 2800 | 8'), ('Poco', 'M2102J20SG', 'Adreno (TM) 660', 'Android OS 13 / API-33', 2400, 1080, '395', 5602, 'ARM64 FP ASIMD AES | 2960 | 8')]
    brand, model, gpu, os_ver, sw, sh, dpi, mem, proc = random.choice(dev_list)
    dev = {'unique_device_id': f'Google|{uuid.uuid4()}', 'brand': brand, 'model': model, 'gpu_renderer': gpu, 'system_software': os_ver, 'screen_width': sw, 'screen_height': sh, 'screen_dpi': dpi, 'memory': mem, 'processor_details': proc, 'client_ip': random.choice([f'103.{random.randint(4, 15)}.{random.randint(0, 255)}.{random.randint(1, 254)}', f'27.{random.randint(123, 147)}.{random.randint(0, 255)}.{random.randint(1, 254)}', f'202.{random.randint(134, 140)}.{random.randint(0, 255)}.{random.randint(1, 254)}', f'110.{random.randint(232, 235)}.{random.randint(0, 255)}.{random.randint(1, 254)}'])}
    _DEVICES_MEMORY_CACHE[key] = dev
    _bg_write_json(DEVICES_FILE, dict(_DEVICES_MEMORY_CACHE), indent=2)
    return dev
_DNS_CACHE: Dict[str, Tuple[str, float]] = {}
_DNS_CACHE_TTL = 300.0

def _make_ipv4_http_client() -> httpx.AsyncClient:
    lim = httpx.Limits(max_connections=150, max_keepalive_connections=60)
    try:
        tr = httpx.AsyncHTTPTransport(verify=False, local_address='0.0.0.0', retries=1)
        return httpx.AsyncClient(verify=False, timeout=10.0, limits=lim, transport=tr)
    except Exception:
        return httpx.AsyncClient(verify=False, timeout=10.0, limits=lim)
client = _make_ipv4_http_client()

async def resolve_host_cloudflare(hostname, fallback_tcp: bool=False):
    if not hostname:
        return hostname
    h = str(hostname).strip()
    parts = h.split('.')
    if len(parts) == 4 and all((p.isdigit() and 0 <= int(p) <= 255 for p in parts)):
        return h
    now = time.time()
    cached = _DNS_CACHE.get(h)
    if cached and now < cached[1]:
        return cached[0]
    try:
        loop = asyncio.get_running_loop()
        info = await asyncio.wait_for(loop.getaddrinfo(h, None, family=socket.AF_INET), timeout=2.0)
        if info:
            ip = info[0][4][0]
            _DNS_CACHE[h] = (ip, now + _DNS_CACHE_TTL)
            return ip
    except Exception:
        pass
    for doh_url, doh_hdrs in ((f'https://1.1.1.1/dns-query?name={h}&type=A', {'accept': 'application/dns-json', 'Host': 'cloudflare-dns.com'}), (f'https://8.8.8.8/resolve?name={h}&type=A', {'accept': 'application/json'})):
        try:
            r = await client.get(doh_url, headers=doh_hdrs, timeout=2.5)
            if r.status_code == 200:
                answers = r.json().get('Answer') or []
                ips = [a['data'] for a in answers if a.get('type') == 1 and a.get('data')]
                if ips:
                    ip = ips[0]
                    _DNS_CACHE[h] = (ip, now + _DNS_CACHE_TTL)
                    return ip
        except Exception:
            pass
    return '202.81.106.94' if fallback_tcp else h

def optimize_tcp_socket(sock):
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
    except Exception:
        pass

def optimize_udp_socket(sock):
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 262144)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 262144)
    except Exception:
        pass
headers = {'User-Agent': 'UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)', 'Accept': '*/*', 'Accept-Encoding': 'deflate, gzip', 'Content-Type': 'application/x-www-form-urlencoded', 'X-Unity-Version': '2018.4.12f1', 'X-GA-SV': '1791861029', 'X-GA': 'v1 1', 'ReleaseVersion': 'OB55'}
AES_KEY = b'Yg&tc%DEuh6%Zc^8'
AES_IV = b'6oyZDr22E3ychjM%'
CRC7_TABLE = bytes([0, 9, 18, 27, 36, 45, 54, 63, 72, 65, 90, 83, 108, 101, 126, 119, 25, 16, 11, 2, 61, 52, 47, 38, 81, 88, 67, 74, 117, 124, 103, 110, 50, 59, 32, 41, 22, 31, 4, 13, 122, 115, 104, 97, 94, 87, 76, 69, 43, 34, 57, 48, 15, 6, 29, 20, 99, 106, 113, 120, 71, 78, 85, 92, 100, 109, 118, 127, 64, 73, 82, 91, 44, 37, 62, 55, 8, 1, 26, 19, 125, 116, 111, 102, 89, 80, 75, 66, 53, 60, 39, 46, 17, 24, 3, 10, 86, 95, 68, 77, 114, 123, 96, 105, 30, 23, 12, 5, 58, 51, 40, 33, 79, 70, 93, 84, 107, 98, 121, 112, 7, 14, 21, 28, 35, 42, 49, 56, 65, 72, 83, 90, 101, 108, 119, 126, 9, 0, 27, 18, 45, 36, 63, 54, 88, 81, 74, 67, 124, 117, 110, 103, 16, 25, 2, 11, 52, 61, 38, 47, 115, 122, 97, 104, 87, 94, 69, 76, 59, 50, 41, 32, 31, 22, 13, 4, 106, 99, 120, 113, 78, 71, 92, 85, 34, 43, 48, 57, 6, 15, 20, 29, 37, 44, 55, 62, 1, 8, 19, 26, 109, 100, 127, 118, 73, 64, 91, 82, 60, 53, 46, 39, 24, 17, 10, 3, 116, 125, 102, 111, 80, 89, 66, 75, 23, 30, 5, 12, 51, 58, 33, 40, 95, 86, 77, 68, 123, 114, 105, 96, 14, 7, 28, 21, 42, 35, 56, 49, 70, 79, 84, 93, 98, 107, 112, 121])
_DELTA = 2654435769
_ROUNDS = 16
_FIELD_SIZES = {0: 1, 1: 2, 2: 2, 3: 1, 4: 2}
_FIELD_NAMES = {0: 'sendOption', 1: 'cmd', 2: 'orderId', 3: 'flags', 4: 'length'}

class Colors:
    GREEN = '\x1b[92m'
    FAIL = '\x1b[91m'
    WARNING = '\x1b[93m'
    CYAN = '\x1b[96m'
    MAGENTA = '\x1b[95m'
    WHITE = '\x1b[97m'
    HEADER = '\x1b[95m'
    ENDC = '\x1b[0m'
    RESET = '\x1b[0m'

def _pb(tag, t, color=Colors.WHITE):
    try:
        _ui_push({' ✓': 'success', ' ✗': 'error', ' !': 'warning'}.get(tag, 'info'), t)
    except Exception:
        pass
    try:
        if _UI_DASHBOARD_ACTIVE:
            return
        if not isinstance(bot_state, _StubState):
            return
        t_str = datetime.now().strftime('%H:%M:%S')
        print(f'{color}[{t_str}] [{ADMIN_NAME}{tag}] {t}{Colors.RESET}', flush=True)
    except Exception:
        pass

def print_colored(t, c=Colors.WHITE):
    _pb('', t, c)
    try:
        bot_state.log(t, 'info')
    except Exception:
        pass

def print_success(t):
    _pb(' ✓', t, Colors.GREEN)
    try:
        bot_state.log(t, 'success')
    except Exception:
        pass

def print_error(t):
    _pb(' ✗', t, Colors.FAIL)
    try:
        bot_state.log(t, 'error')
    except Exception:
        pass

def print_warning(t):
    _pb(' !', t, Colors.WARNING)
    try:
        bot_state.log(t, 'warning')
    except Exception:
        pass

def print_info(t):
    _pb(' i', t, Colors.CYAN)
    try:
        bot_state.log(t, 'info')
    except Exception:
        pass

def get_proto_field(d, key, default=None):
    if not d or not isinstance(d, dict):
        return default
    if key in d:
        v = d[key].get('data')
        return v if v is not None else default
    if str(key) in d:
        v = d[str(key)].get('data')
        return v if v is not None else default
    return default
_match_counters: Dict[str, int] = {}
_match_counter_lock = asyncio.Lock()
_active_match_tasks: Dict[str, set] = {}
_clan_file_lock = threading.Lock()

def register_match_task(uid: Any, task: asyncio.Task):
    k = str(uid)
    s = _active_match_tasks.setdefault(k, set())
    s.add(task)

    def _done(_t):
        try:
            _active_match_tasks.get(k, set()).discard(_t)
        except Exception:
            pass
    task.add_done_callback(_done)

def cancel_matches_for_uid(uid: Any):
    k = str(uid)
    tasks = list(_active_match_tasks.pop(k, set()))
    for t in tasks:
        if t and (not t.done()):
            try:
                t.cancel()
            except Exception:
                pass

async def _inc_match(uid):
    async with _match_counter_lock:
        _match_counters[uid] = _match_counters.get(uid, 0) + 1
        return _match_counters[uid]

async def _dec_match(uid):
    async with _match_counter_lock:
        if uid in _match_counters and _match_counters[uid] > 0:
            _match_counters[uid] -= 1
        return _match_counters.get(uid, 0)

async def _get_match_count(uid):
    async with _match_counter_lock:
        return _match_counters.get(uid, 0)

async def _get_total_match_count():
    async with _match_counter_lock:
        return sum(_match_counters.values())

def _new_team_state():
    return {'peers': {}, 'known_uids': set(), 'fixed_leader': None, 'leader_uid': None, 'team_code': None, 'pk_code': None, 'searching': False, 'search_started_at': None, 'epoch': 0, 'consecutive_search_timeouts': 0, 'failed_squad_attempts': 0, 'relogin_epoch': 0, 'members': set(), 'confirmed_members': set(), 'last_accept': {}, 'ready_event': None, 'members_lock': asyncio.Lock(), 'lock': asyncio.Lock()}

async def _trigger_squad_recycle(ts: dict, reason: str='Squad recycle', count_failure: bool=False):
    full_reset = False
    async with ts['lock']:
        ts['epoch'] = int(ts.get('epoch', 0)) + 1
        ts['searching'] = False
        ts['search_started_at'] = None
        ts['team_code'] = None
        ts['pk_code'] = None
        ts['last_accept'] = {}
        if count_failure:
            ts['failed_squad_attempts'] = int(ts.get('failed_squad_attempts', 0)) + 1
            if ts['failed_squad_attempts'] >= MAX_SQUAD_FAILS_RECONNECT:
                ts['failed_squad_attempts'] = 0
                ts['relogin_epoch'] = int(ts.get('relogin_epoch', 0)) + 1
                full_reset = True
        if ts.get('fixed_leader'):
            ts['leader_uid'] = ts['fixed_leader']
        ev = ts.get('ready_event')
        if ev is not None:
            ev.set()
    await _team_member_reset(keep_leader=False, ts=ts)
    if full_reset:
        try:
            bot_state.increment_reconnect_cycle()
        except Exception:
            pass
        print_warning(f"[SQUAD] {reason} ({MAX_SQUAD_FAILS_RECONNECT}/{MAX_SQUAD_FAILS_RECONNECT} fails) -> All offline & reconnecting!")
    else:
        print_warning(f"[SQUAD] {reason} (cycle #{ts['epoch']})")
_team_state = _new_team_state()
_team_states: Dict[str, dict] = {'default': _team_state}

def _get_team_state(group_id: Optional[str]=None) -> dict:
    gid = str(group_id or 'default')
    if gid not in _team_states:
        _team_states[gid] = _new_team_state()
    return _team_states[gid]

async def _team_member_join(uid, ts=None, confirmed: bool=False):
    ts = ts or _team_state
    uid = str(uid)
    async with ts['members_lock']:
        before = len(ts['members'])
        ts['members'].add(uid)
        if confirmed:
            ts.setdefault('confirmed_members', set()).add(uid)
        after = len(ts['members'])
    if after != before:
        print_success(f'[TEAM]  In team ({after}/{TEAM_SIZE}) | joined: {uid}')
        if after >= TEAM_SIZE:
            ev = ts.get('ready_event')
            if ev is not None:
                ev.set()
        try:
            for p_uid in list(ts['peers'].keys()):
                role = 'LEADER' if ts['leader_uid'] == p_uid else 'MEMBER'
                joined = p_uid in ts['members']
                tag = f'IN_TEAM ({after}/{TEAM_SIZE}) [{role}]' if joined else f'JOINING ({after}/{TEAM_SIZE}) [{role}]'
                bot_state.update_status(p_uid, tag, await _get_match_count(p_uid))
        except Exception:
            pass
    return after

async def _team_member_leave(uid, ts=None):
    ts = ts or _team_state
    async with ts['members_lock']:
        ts['members'].discard(str(uid))
        ts.setdefault('confirmed_members', set()).discard(str(uid))

async def _team_member_count(ts=None):
    ts = ts or _team_state
    async with ts['members_lock']:
        return len(ts['members'])

async def _team_member_reset(keep_leader=True, ts=None):
    ts = ts or _team_state
    async with ts['members_lock']:
        ts['members'].clear()
        ts.setdefault('confirmed_members', set()).clear()
        if keep_leader and ts['leader_uid']:
            ts['members'].add(ts['leader_uid'])
            ts['confirmed_members'].add(ts['leader_uid'])
_token_cache_memo = {}
_token_cache_memo_time = 0.0
_TOKEN_CACHE_MEMO_TTL = 60.0

def _json_serializer(obj):
    if isinstance(obj, (bytes, bytearray)):
        return {'__bytes_hex__': bytes(obj).hex()}
    raise TypeError(f'not serializable: {type(obj)}')

def _json_deserializer(obj):
    if isinstance(obj, dict):
        if '__bytes_hex__' in obj and len(obj) == 1:
            try:
                return bytes.fromhex(obj['__bytes_hex__'])
            except Exception:
                return b''
        return {k: _json_deserializer(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_deserializer(x) for x in obj]
    return obj

def _load_token_cache():
    global _token_cache_memo, _token_cache_memo_time
    now = time.time()
    if _token_cache_memo and now - _token_cache_memo_time < _TOKEN_CACHE_MEMO_TTL:
        return _token_cache_memo
    if not os.path.exists(TOKEN_CACHE_FILE):
        return {}
    try:
        with open(TOKEN_CACHE_FILE, 'r', encoding='utf-8') as f:
            content = f.read().strip()
        if not content:
            return {}
        data = json.loads(content)
        if not isinstance(data, dict):
            raise ValueError('root must be dict')
        parsed = _json_deserializer(data)
        _token_cache_memo = parsed
        _token_cache_memo_time = now
        return parsed
    except Exception as e:
        print_error(f'Token cache corrupt -> delete: {e}')
        try:
            os.remove(TOKEN_CACHE_FILE)
        except Exception:
            pass
        return {}

def _save_token_cache(cache):
    global _token_cache_memo, _token_cache_memo_time
    try:
        snap = dict(cache)
        _token_cache_memo = snap
        _token_cache_memo_time = time.time()
        payload = json.dumps(snap, separators=(',', ':'), default=_json_serializer)
        threading.Thread(target=_atomic_write_json_sync, args=(TOKEN_CACHE_FILE, payload), daemon=True).start()
    except Exception as e:
        print_error(f'Cache save: {e}')

def cache_get(uid):
    cache = _load_token_cache()
    e = cache.get(str(uid))
    if e:
        ca = float(e.get('cached_at') or 0)
        if not e.get('token') or (ca > 0 and time.time() - ca > TOKEN_CACHE_TTL):
            cache_invalidate(uid)
            e = None
    if not e:
        if False:
            try:
                with open(ACCOUNTS_FILE, 'r', encoding='utf-8') as f:
                    accs = json.load(f)
                    for a in accs:
                        if str(a.get('uid')) == str(uid):
                            jwt = a.get('jwt_token') or a.get('token')
                            if jwt:
                                e = {'account_id': int(a.get('account_id') or uid), 'nickname': a.get('nickname') or a.get('name') or f'ZX_{str(uid)[-4:]}', 'region': a.get('region', 'BD'), 'level': int(a.get('level', 2) or 2), 'exp': int(a.get('exp', 48) or 48), 'likes': 0, 'token': jwt, 'server_time': int(a.get('server_time') or time.time()), 'aes_ak': bytes.fromhex(a['aes_ak']) if a.get('aes_ak') and isinstance(a['aes_ak'], str) else a.get('aes_ak') or AES_KEY, 'iv_i': bytes.fromhex(a['iv_i']) if a.get('iv_i') and isinstance(a['iv_i'], str) else a.get('iv_i') or AES_IV, 'functional_addrs': a.get('functional_addrs') or '202.81.106.94:39699', 'informational_addrs': a.get('informational_addrs') or '202.81.106.13:39801', 'release_version': 'OB55', 'client_version': '1.132.21', 'server_url': a.get('server_url') or 'https://clientbp.ppmainecoonghj.com', 'login_host': a.get('server_url') or 'https://clientbp.ppmainecoonghj.com', 'login_payload_data': b'', 'auth_type': 'guest', 'auth_uid': str(uid), 'auth_password': a.get('password', ''), 'access_token': a.get('access_token', ''), 'cached_at': time.time()}
                                cache[str(uid)] = e
                                break
            except Exception:
                pass
        if not e and os.path.exists(TEAMS_DIR):
            try:
                for tf in os.listdir(TEAMS_DIR):
                    if tf.startswith('group_') and tf.endswith('.json'):
                        try:
                            with open(os.path.join(TEAMS_DIR, tf), 'r', encoding='utf-8') as tfp:
                                tdata = json.load(tfp)
                                if time.time() - float(tdata.get('created_at') or 0) > TOKEN_CACHE_TTL:
                                    continue
                                for a in tdata.get('accounts', []):
                                    if str(a.get('uid')) == str(uid):
                                        jwt = a.get('jwt_token') or a.get('token')
                                        if jwt:
                                            e = {'account_id': int(a.get('account_id') or uid), 'nickname': a.get('nickname') or a.get('name') or f'ZX_{str(uid)[-4:]}', 'region': tdata.get('region', 'BD'), 'level': int(a.get('level', 2) or 2), 'exp': int(a.get('exp', 48) or 48), 'likes': 0, 'token': jwt, 'server_time': int(a.get('server_time') or time.time()), 'aes_ak': bytes.fromhex(a['aes_ak']) if a.get('aes_ak') and isinstance(a['aes_ak'], str) else a.get('aes_ak') or AES_KEY, 'iv_i': bytes.fromhex(a['iv_i']) if a.get('iv_i') and isinstance(a['iv_i'], str) else a.get('iv_i') or AES_IV, 'functional_addrs': a.get('functional_addrs') or '202.81.106.94:39699', 'informational_addrs': a.get('informational_addrs') or '202.81.106.13:39801', 'release_version': 'OB55', 'client_version': '1.132.21', 'server_url': a.get('server_url') or 'https://clientbp.ppmainecoonghj.com', 'login_host': a.get('server_url') or 'https://clientbp.ppmainecoonghj.com', 'login_payload_data': b'', 'auth_type': 'guest', 'auth_uid': str(uid), 'auth_password': a.get('password', ''), 'access_token': a.get('access_token', ''), 'cached_at': time.time()}
                                            cache[str(uid)] = e
                                            break
                                if e:
                                    break
                        except Exception:
                            pass
            except Exception:
                pass
    if not e or not e.get('token'):
        return None
    _reg_c = str(e.get('region') or 'BD').upper()
    _srv_c = str(e.get('server_url') or '')
    _faddr_c = str(e.get('functional_addrs') or '')
    if _reg_c == 'IND' and ('client.ind.freefiremobile.com' in _srv_c or not _faddr_c or _faddr_c == '202.81.106.94:39699'):
        cache_invalidate(uid)
        return None
    e['server_url'] = _normalize_server_url(e.get('server_url'), _reg_c)
    e['login_host'] = _normalize_server_url(e.get('login_host') or e['server_url'], _reg_c)
    if str(e.get('account_id', '')).isdigit():
        e['account_id'] = int(e['account_id'])
    if not isinstance(e.get('login_payload_data'), (bytes, bytearray)):
        if isinstance(e.get('login_payload_data'), str):
            try:
                e['login_payload_data'] = bytes.fromhex(e['login_payload_data'])
            except Exception:
                e['login_payload_data'] = b''
        else:
            e['login_payload_data'] = b''
    if not e.get('functional_addrs'):
        e['functional_addrs'] = '202.81.106.94:39699'
    if isinstance(e.get('aes_ak'), str) and e['aes_ak']:
        try:
            e['aes_ak'] = bytes.fromhex(e['aes_ak'])
        except Exception:
            e['aes_ak'] = AES_KEY
    elif isinstance(e.get('aes_ak'), dict) and '__bytes_hex__' in e['aes_ak']:
        try:
            e['aes_ak'] = bytes.fromhex(e['aes_ak']['__bytes_hex__'])
        except Exception:
            e['aes_ak'] = AES_KEY
    elif not isinstance(e.get('aes_ak'), (bytes, bytearray)):
        e['aes_ak'] = AES_KEY
    if isinstance(e.get('iv_i'), str) and e['iv_i']:
        try:
            e['iv_i'] = bytes.fromhex(e['iv_i'])
        except Exception:
            e['iv_i'] = AES_IV
    elif isinstance(e.get('iv_i'), dict) and '__bytes_hex__' in e['iv_i']:
        try:
            e['iv_i'] = bytes.fromhex(e['iv_i']['__bytes_hex__'])
        except Exception:
            e['iv_i'] = AES_IV
    elif not isinstance(e.get('iv_i'), (bytes, bytearray)):
        e['iv_i'] = AES_IV
    return e

def cache_set(uid, data):
    cache = _load_token_cache()
    e = dict(data)
    jitter = random.uniform(-TOKEN_CACHE_TTL * 0.2, TOKEN_CACHE_TTL * 0.2)
    e['cached_at'] = time.time() + jitter
    cache[str(uid)] = e
    _save_token_cache(cache)
    if DEBUG_TEAM_PACKETS:
        print_success(f'[CACHE] Saved UID {uid}')

def cache_invalidate(uid):
    cache = _load_token_cache()
    if str(uid) in cache:
        del cache[str(uid)]
        _save_token_cache(cache)

def _update_cache_profile(data, level, exp):
    try:
        keys = []
        if data.get('auth_uid'):
            keys.append(str(data['auth_uid']))
        if data.get('auth_token'):
            keys.append(f"tok_{data['auth_token'][:20]}")
        if not keys:
            return
        cache = _load_token_cache()
        ch = False
        for k in keys:
            if k in cache and isinstance(cache[k], dict):
                cache[k]['level'] = level
                cache[k]['exp'] = exp
                ch = True
        if ch:
            _save_token_cache(cache)
    except Exception:
        pass

async def aes_encrypt(payload, key, iv):
    return AES.new(key, AES.MODE_CBC, iv).encrypt(pad(payload, AES.block_size))

async def get_playstore_version():
    loop = asyncio.get_event_loop()
    res = await loop.run_in_executor(None, lambda: play_scraper('com.dts.freefireth', lang='hi', country='id'))
    return res.get('version')
_VER_CACHE: Dict[str, Tuple[Tuple, float]] = {}
_VER_CACHE_LOCK = asyncio.Lock()
_VERCFG_SIGN_CACHE: Dict[str, str] = {}
_APP_VER_CACHE: Dict[str, Tuple[str, float]] = {}
DEFAULT_VERCFG_SIGN = 'c8e41b7a93f02d56e1a94c7b8203f5d1'

def version_config_invalidate():
    _VER_CACHE.clear()
    print_warning('[VERSION] Cache invalidated')

async def _get_app_version_async(reg: str) -> str:
    now = time.time()
    cached = _APP_VER_CACHE.get(reg)
    if cached and now - cached[1] < 21600.0:
        return cached[0]
    prof = _get_region_profile(reg)
    try:
        ver = await asyncio.wait_for(asyncio.to_thread(get_app_version, reg), timeout=2.5)
        ver = ver or prof['default_client_version']
    except Exception:
        ver = prof['default_client_version']
    _APP_VER_CACHE[reg] = (ver, now)
    return ver

async def version_config(region='ID'):
    reg = str(region or 'BD').upper()
    now = time.time()
    if reg in _VER_CACHE and now - _VER_CACHE[reg][1] < 7200.0:
        return _VER_CACHE[reg][0]
    async with _VER_CACHE_LOCK:
        if reg in _VER_CACHE and time.time() - _VER_CACHE[reg][1] < 7200.0:
            return _VER_CACHE[reg][0]
        app_version = await _get_app_version_async(reg)
        lang = REGION_LANG.get(reg, 'en')
        url = f'https://version.ggwhitehawk.com/live/ver.php?version={app_version}&lang={lang}&device=android&channel=android&appstore=googleplay&region={reg}&whitelist_version=1.3.0&whitelist_sp_version=1.0.0'
        try:
            r = await client.get(url)
            r.raise_for_status()
            d = r.json()
            su = d.get('server_url')
            rv = d.get('remote_version')
            lr = d.get('latest_release_version')
            gops = [u.strip() for u in d.get('gop_url', '').split(';') if u.strip()]
            gop_1 = gops[0] if gops else 'https://ffmconnect.ppmainecoonghj.com'
            if d.get('vercfg_sign'):
                _VERCFG_SIGN_CACHE[reg] = str(d['vercfg_sign'])
            if su:
                res = (lr or 'OB55', rv or '1.132.21', su, gop_1, app_version)
                _VER_CACHE[reg] = (res, time.time())
                return res
        except Exception as e:
            print_error(f'[VERCONFIG] {e}')
        fallback = ('OB55', '1.132.21', 'https://loginbp.ppmainecoonghj.com/', 'https://ffmconnect.ppmainecoonghj.com', app_version or '1.132.21')
        _VER_CACHE[reg] = (fallback, time.time())
        return fallback

async def get_access_token(uid, password):
    url = 'https://100067.connect.garena.com/oauth/guest/token/grant'
    hdrs = {'Host': '100067.connect.garena.com', 'User-Agent': 'Dalvik/2.1.0 (Linux; U; Android 12; SM-G998B Build/SP1A.210812.016)', 'Content-Type': 'application/x-www-form-urlencoded', 'Accept-Encoding': 'gzip, deflate, br', 'Connection': 'close'}
    data = {'uid': str(uid), 'password': password, 'response_type': 'token', 'client_type': '2', 'client_secret': HEX_KEY, 'client_id': '100067'}
    _BAN_CODES = {1013, 1014, 1015, 10013, 10014, 10015, 4026531857}
    _BAN_WORDS = ('ban', 'suspend', 'frozen', 'freeze', 'terminated', 'blocked', 'disabled', 'restricted')
    for attempt in range(5):
        try:
            r = await client.post(url, headers=hdrs, data=data)
            if r.status_code == 403:
                print_error(f'[BANNED] Account {uid} HTTP 403')
                return 'BANNED'
            if r.status_code == 200:
                j = r.json()
                oid = j.get('open_id')
                at = j.get('access_token')
                pf = j.get('platform', 4)
                if oid and at:
                    return (oid, at, pf)
                ec = j.get('error_code') or j.get('code') or j.get('errno')
                em = str(j.get('error_message') or j.get('msg') or '').lower()
                if ec in _BAN_CODES or any((w in em for w in _BAN_WORDS)):
                    print_error(f'[BANNED] Account {uid} banned/suspended (code={ec})')
                    return 'BANNED'
            if r.status_code == 429:
                await asyncio.sleep(2.0 * (attempt + 1) + random.uniform(0.5, 1.5))
                continue
        except Exception:
            pass
        await asyncio.sleep(random.uniform(0.3, 0.8))
    return None

async def parse_results(parsed):
    out = {}
    for r in parsed:
        fd = {'wire_type': r.wire_type}
        if r.wire_type in ('varint', 'string', 'bytes'):
            fd['data'] = r.data
        elif r.wire_type == 'length_delimited':
            fd['data'] = await parse_results(r.data.results)
        out[r.field] = fd
    return out

async def decode_protobuf(data):
    parsed = Parser().parse(data)
    return json.dumps(await parse_results(parsed))

def _manual_dict_to_pb(d):
    if not isinstance(d, dict):
        return d
    out = {}
    for k, v in d.items():
        if isinstance(v, dict):
            out[str(k)] = {'wire_type': 'length_delimited', 'data': _manual_dict_to_pb(v)}
        elif isinstance(v, int):
            out[str(k)] = {'wire_type': 'varint', 'data': v}
        else:
            out[str(k)] = {'wire_type': 'string', 'data': v}
    return out

def decode_protobuf_dict_safe(data):
    try:
        if isinstance(data, (bytes, bytearray, memoryview)):
            raw = bytes(data)
            hex_s = raw.hex()
        else:
            hex_s = str(data)
            raw = bytes.fromhex(hex_s)
        man = _decode_proto_manual(raw)
        if man:
            return _manual_dict_to_pb(man)
        parsed = Parser().parse(hex_s)
        return _recursive_dict(parsed)
    except Exception:
        try:
            hex_s = data.hex() if isinstance(data, (bytes, bytearray, memoryview)) else str(data)
            parsed = Parser().parse(hex_s)
            return _recursive_dict(parsed)
        except Exception:
            return {}

def _recursive_dict(results):
    out = {}
    for r in results:
        fd = {'wire_type': r.wire_type}
        if r.wire_type in ('varint', 'string', 'bytes'):
            fd['data'] = r.data
        elif r.wire_type == 'length_delimited':
            if hasattr(r.data, 'results'):
                fd['data'] = _recursive_dict(r.data.results)
            elif isinstance(r.data, list):
                fd['data'] = _recursive_dict(r.data)
            else:
                fd['data'] = str(r.data)
        out[str(r.field)] = fd
    return out

def _decode_proto_manual(data):
    result = {}
    offset = 0
    data_len = len(data)
    while offset < data_len:
        header = 0
        shift = 0
        while offset < data_len:
            b = data[offset]
            offset += 1
            header |= (b & 127) << shift
            if not b & 128:
                break
            shift += 7
            if shift > 28:
                break
        if header == 0:
            break
        fn = header >> 3
        wt = header & 7
        if fn == 0:
            break
        if wt == 0:
            v = 0
            shift = 0
            while offset < data_len:
                b = data[offset]
                offset += 1
                v |= (b & 127) << shift
                if not b & 128:
                    break
                shift += 7
                if shift > 63:
                    break
            result[fn] = v
        elif wt == 2:
            length = 0
            shift = 0
            while offset < data_len:
                b = data[offset]
                offset += 1
                length |= (b & 127) << shift
                if not b & 128:
                    break
                shift += 7
                if shift > 28:
                    break
            if length > data_len - offset:
                break
            value = data[offset:offset + length]
            offset += length
            try:
                s = value.decode('utf-8')
                if s and all((31 < ord(c) < 127 or ord(c) in (9, 10, 13) for c in s)):
                    result[fn] = s
                else:
                    nested = _decode_proto_manual(value)
                    result[fn] = nested if nested else value.hex()
            except UnicodeDecodeError:
                nested = _decode_proto_manual(value)
                result[fn] = nested if nested else value.hex()
        elif wt == 5:
            offset += 4
        elif wt == 1:
            offset += 8
        else:
            break
    return result

def encode_varint(n):
    if n < 0:
        return b''
    out = bytearray()
    while True:
        b = n & 127
        n >>= 7
        if n:
            b |= 128
        out.append(b)
        if not n:
            break
    return bytes(out)

def build_proto(fields):
    parts = []
    for k, v in fields.items():
        if isinstance(v, dict):
            nested = build_proto(v)
            parts.append(encode_varint(k << 3 | 2) + encode_varint(len(nested)) + nested)
        elif isinstance(v, int):
            parts.append(encode_varint(k << 3 | 0) + encode_varint(v))
        elif isinstance(v, (str, bytes)):
            ev = v.encode() if isinstance(v, str) else v
            parts.append(encode_varint(k << 3 | 2) + encode_varint(len(ev)) + ev)
    return b''.join(parts)

def encrypt_api(plain_hex):
    return AES.new(AES_KEY, AES.MODE_CBC, AES_IV).encrypt(pad(bytes.fromhex(plain_hex), AES.block_size)).hex()

def encrypt_api_bytes(plain_bytes):
    return AES.new(AES_KEY, AES.MODE_CBC, AES_IV).encrypt(pad(plain_bytes, AES.block_size))
encrypt_aes = encrypt_api

def _pb_varint(fn, val):
    return encode_varint(fn << 3 | 0) + encode_varint(val)

def _pb_length(fn, val):
    enc = val.encode('utf-8') if isinstance(val, str) else val
    return encode_varint(fn << 3 | 2) + encode_varint(len(enc)) + enc

def create_proto(fields):
    packet = bytearray()
    for field, value in fields.items():
        if isinstance(field, str):
            field = int(field)
        if isinstance(value, dict):
            packet.extend(_pb_length(field, bytes(create_proto(value))))
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, dict):
                    packet.extend(_pb_length(field, bytes(create_proto(item))))
                elif isinstance(item, str):
                    packet.extend(_pb_length(field, item))
                elif isinstance(item, (bytes, bytearray)):
                    packet.extend(_pb_length(field, bytes(item)))
                elif isinstance(item, bool):
                    packet.extend(_pb_varint(field, 1 if item else 0))
                elif isinstance(item, int):
                    packet.extend(_pb_varint(field, item))
        elif isinstance(value, bool):
            packet.extend(_pb_varint(field, 1 if value else 0))
        elif isinstance(value, int):
            packet.extend(_pb_varint(field, value))
        elif isinstance(value, str):
            packet.extend(_pb_length(field, value))
        elif isinstance(value, (bytes, bytearray)):
            packet.extend(_pb_length(field, bytes(value)))
    return bytes(packet)

def create_packet(Pk, N, K, V):
    if isinstance(K, str):
        K = bytes.fromhex(K) if len(K) == 32 else K.encode()
    if isinstance(V, str):
        V = bytes.fromhex(V) if len(V) == 32 else V.encode()
    PkEnc = AES.new(K, AES.MODE_CBC, V).encrypt(pad(bytes.fromhex(Pk), 16)).hex()
    L = len(PkEnc) // 2
    hexlen = hex(L)[2:]
    if len(hexlen) % 2 != 0:
        hexlen = '0' + hexlen
    pad_len = 12 - len(N) - len(hexlen)
    if pad_len < 0:
        pad_len = 0
    return bytes.fromhex(N + '0' * pad_len + hexlen + PkEnc)

def _sq_prefix(base, region='BD'):
    reg = str(region).upper() if region else 'BD'
    if reg in ('ID', 'BD'):
        return base + '19'
    if reg == 'IND':
        return base + '14'
    return base + '15'
OB55_MAP_RESOURCES = [{1: 3, 2: 394}, {1: 4, 2: 391}, {1: 5, 2: 192}, {1: 29, 2: 204}, {1: 22, 2: 120}, {1: 14, 2: 175}, {1: 21}]

def create_team(key, iv, region='BD', game_version='1.132.21', mode=1, match_mode=1):
    region = str(region).upper() if region else 'BD'
    cmd = _sq_prefix('05', region)
    fields = {1: 1, 2: {2: bytes.fromhex('01'), 3: int(mode), 4: 3, 5: 'en', 8: {1: 'IDC3', 2: 123, 3: region}, 9: 2, 10: bytes.fromhex('01090a0b1219202729'), 11: 1, 13: int(match_mode), 14: {1: '08FBA33B4BABE2790205390333330000009700050092005F72697EB2134DCBB2467625142201040e38e848dc0e748c3f6aa04d81000000ff1113090dcacfa16d', 2: 478, 3: '7e585d55', 4: 'y[Z]', 6: 12, 7: '15686677735a7506101c', 8: str(game_version), 9: 3, 10: 1, 11: '03626253513637754174'}, 19: 329, 21: bytes.fromhex('374f521955'), 24: OB55_MAP_RESOURCES, 27: 'a_6534489873065906362'}}
    return create_packet(create_proto(fields).hex(), cmd, key, iv)

def team_fresh(account_id, key, iv, region='BD'):
    cmd = _sq_prefix('05', region)
    return create_packet(create_proto({1: 72, 2: {1: int(account_id)}}).hex(), cmd, key, iv)

def invite_player_in_team(target_uid, key, iv, region='BD'):
    reg = str(region).upper() if region else 'BD'
    return create_packet(create_proto({1: 2, 2: {1: int(target_uid), 2: reg, 4: 1}}).hex(), _sq_prefix('05', region), key, iv)

def accept_team_invite(target_uid, group_id, key, iv, region='BD', game_version='1.132.21'):
    reg = str(region).upper() if region else 'BD'
    fields = {1: 4, 2: {1: int(target_uid), 3: int(target_uid), 4: bytes.fromhex('0107090a0b120f19202729'), 8: 1, 9: {1: '08FBA33B0522052002041B0222220007000C00010004000547E265AE1080779546762514110104076fa2e8770e748c3f6a68ed75000000ff08080500cacfa16d', 2: 235, 3: {14: 80, 11: 86}, 4: '{Y\\R', 6: 13, 7: {2: 4}, 8: str(game_version or '1.132.21'), 9: 2, 10: 1, 11: '0362625351'}, 10: str(group_id), 11: {'1': 'IDC3', '2': 107, '3': reg}, 13: 'en', 16: '374f5219', 20: {1: 21}, 23: 'a_6534489873065906362', 24: 'https://dl-sg-production.freefiremobile.com/', 27: {1: 2, 2: 4}}}
    return create_packet(create_proto(fields).hex(), _sq_prefix('05', region), key, iv)

def start_match_team(account_id, key, iv, region='BD', mode=1, match_mode=1):
    cmd = _sq_prefix('05', region)
    reg = str(region).upper() if region else 'BD'
    fields = {1: 9, 2: {1: int(account_id), 3: int(mode), 4: 3, 7: {1: 'IDC3', 2: 410, 3: reg}, 8: int(match_mode), 13: int(match_mode), 14: int(match_mode)}}
    return create_packet(create_proto(fields).hex(), cmd, key, iv)

def ready_for_game(uid, key, iv, region='BD'):
    cmd = _sq_prefix('05', region)
    return create_packet(create_proto({1: 15, 2: {1: int(uid), 2: 1}}).hex(), cmd, key, iv)
REGION_PROFILES: Dict[str, Dict[str, Any]] = {'IND': {'pkg_name': 'com.garena.game.ffi', 'apk_hash': 'dd9d4c174e0472d34b7fd34bd5924bc9', 'app_dir': '/data/app/~~OlJmIW-Yzl-44x2WnJP4Nw==/com.garena.game.ffi-_eDk_pQQMiFk1YUeqwJBvQ==', 'lib_arch': 'arm64', 'lib_field_73': 3, 'lib_field_76': 3, 'cpu_arch_field_81': '64', 'cpu_details': 'ARM64 FP ASIMD AES | 2200 | 8', 'screen_w': 2340, 'screen_h': 1080, 'dpi': '295', 'mem_field_16': 5586, 'gpu_renderer': 'Mali-G57 MC2', 'gpu_version': 'OpenGL ES 3.2 v1.r38p1', 'model': 'samsung SM-A155F', 'os_version': 'Android OS 14 / API-34 (UP1A.231005.007/E156BXXS6AYD4)', 'carrier': 'airtel', 'net_type': 'CarrierDataNetwork', 'net_apn': 'airtel', 'net_gen': '4G', 'city': 'Coimbatore', 'state': 'TN', 'client_version_code': '2019121269', 'memory_sig_94': 'KqsHT54jON6bxITmlrRyOrXWBqKqZ4BoqPzT/mhtriAfRt2dt7gC8pnAJfj11alcEUA5sD8BshSYQhxXT9RFmU6YzcI1FKK4MwxJcF4+kvelPD1H', 'storage_95': 111207, 'hotfix_106': 'https://dl-tata.freefireind.in/live/ABHotUpdates/|https://core-tata.freefireind.in/live/ABHotUpdates/|dff941d41e6e3a9e76f05ed71fdc8d87', 'hotfix_hash_107': '1.6168622e0868ddbd', 'mem_60': 108009, 'mem_61': 3859, 'mem_62': 5023, 'mem_64': 3987, 'mem_65': 108009, 'mem_66': 3987, 'mem_67': 108009, 'field_70': 4, 'region_code_26': 'IND', 'field_104': 11921, 'default_client_version': '1.134.14', 'play_pkg': 'com.garena.game.ffi'}, 'DEFAULT': {'pkg_name': 'com.dts.freefireth', 'apk_hash': 'b8e0cd5e295eee42f5860d3c86e483dd', 'app_dir': '/data/app/~~yACsV8QOk9OexgajWQP30A==/com.dts.freefireth-Bi_wPVrrhYM2nYncc29q7Q==', 'lib_arch': 'arm', 'lib_field_73': 2, 'lib_field_76': 1, 'cpu_arch_field_81': '32', 'cpu_details': 'ARMv7 VFPv3 NEON | 2002 | 8', 'screen_w': 1672, 'screen_h': 750, 'dpi': '338', 'mem_field_16': 3702, 'gpu_renderer': 'Mali-G52', 'gpu_version': 'OpenGL ES 3.2 v1.r38p1-01bet0-mbs2v41_0.6d20ec041e51b2f2d25dfc265586ebe8', 'model': 'samsung SM-E135F', 'os_version': 'Android OS 14 / API-34 (UP1A.231005.007/E135FXXSEEZE2)', 'carrier': 'airtel', 'net_type': 'CarrierDataNetwork', 'net_apn': 'airtel', 'net_gen': 'Cellular', 'city': 'Khulna', 'state': 'D', 'client_version_code': '2019121229', 'memory_sig_94': 'KqsHT3Yeqo3RLRl8efNiL3aL/1SHwlSrtK0DwNAqdkNBQz70TeVy+icaIwuR3UK4b65Uf3IG5xBFEv0uu+jQZI+rOYCmNCsXjJT4QcZaYgoaaUGG', 'storage_95': 111107, 'hotfix_106': 'https://dl-bs.ggpolarbear.com/live/ABHotUpdates/|https://core-bs.ggpolarbear.com/live/ABHotUpdates/|6b2078db9d22dd98f8e9386a39af8462', 'hotfix_hash_107': 'c8e41b7a93f02d56e1a94c7b8203f5d1', 'mem_60': 52037, 'mem_61': 5355, 'mem_62': 3723, 'mem_64': 5483, 'mem_65': 52037, 'mem_66': 5483, 'mem_67': 52037, 'field_70': 2, 'region_code_26': 'ID', 'field_104': 53792, 'default_client_version': '1.132.21', 'play_pkg': 'com.dts.freefireth'}}

def _get_region_profile(region: str) -> Dict[str, Any]:
    return REGION_PROFILES.get((region or 'ID').upper(), REGION_PROFILES['DEFAULT'])

def get_app_version(region: str='ID') -> str:
    prof = _get_region_profile(region)
    try:
        return play_scraper(prof['play_pkg']).get('version') or prof['default_client_version']
    except Exception:
        return prof['default_client_version']
_BRR_14_1 = '088B823F5EADA61E020101000000000000130002001100014F7328B60F0000004676251400000000000000000000000000000000000000ff00000000cacfa16d'
_BRR_14_3 = '7e585b531407064e5c060f5c545605510454060e0f565a0855000f5700035a530501545107070f061109074b7d5c47424e1e061e091f1409034b0651787401576e46627e7d644e407464567f730e770f637c047f7f051506447b5a645670557f4279637f76515773704f597657585a5b565764410b115e59594c1e647e1a714642094a606a66470644425348544360134b7f4e400f6f7d705d426a1e410e0a150701447c7d404954417d7c43047e42537d64797c07467f780c5c6e0e797e0b140e4a460f6618536265196d0f7241625c4453437e5d4e1d7819574e44790c14044b1d704a5c70461740565e78586c404f455a5a03070f634e0640517f0a1b084b734f02707b5b4f79080300447a664575624c725b7d5552565b5c02051506004d060f475f4e737f7d5f0c677342414c7066536701705f70615d4c510f1b054b701a0652646507764e1d055e055f600257431957057013771c61070b150644504e7f50407c6e770763610345696871036442551d4b4c007f74720b1404064e49710113505e4479517a405363634a434207004e78014d5f784f700a15024a59444b5f7f5e5f5c774554435f1362705041547c6641190b6c6c4005'
_BRR_14_7 = '1c07444b420505050507161c627f716373697b5f547150535453'
_BRR_14_11 = 'bbSQ68RnTqvPAtV2KyoVlUpGpMXJXdsTiFVIfJ+7BSOgmZQUjUvIfl0abSNF8A1HaobXTtLCKIlke271rUesYIqWs6tBxcqptWSENyp+OpIiHEebgPPkp8mJfTKx7/xyTOd5+r5nUtDiWOsvk4x70kFRzYYsXslFyxgcs7i+Gd8pistEh4oIKBhK/pqObAPonP2MRfykXVlwr2aqYNWaiKvwg160yg5QMrxBhKPEktDUEREOLOOqTn7BgyPCchOSmO3O8665pTjHzZx4wKV+Hz7KcuPNqZMWBrsFwcw8/eACZfvSWDZKhXivvchspGQatFjdQV83z+czsP+ALOPx2Rvf1Yw1LAp5PgOw2clCOQ9hOxyyv8mq4RDK1cJDGOT/L8xrv08eZpExjA7g5P6uf0B8To3U8sKTKHevbdoRAC/lUfWL9PaS6jLp9cN9VLgpe1/xpLkc8dw9X4PpGswKOeeuR2Vm8oX15lhOWj3oLMfzgXssimHxrAQrRG/nHre5Nn4cXhnA/MAG3SrDErspw+lquHeq4ZGjUpxo+fjKk2SymcYgAO2RW0IsyV9b9vJ5j771OZd2PJs05ThGtVgFA/hWg/tAmYv5S0y4y52b1AOiaqtkmp6HNjguqYIaE90v5uOmlBOBeMwMD/Lb3mRs9vQRTZNxN3nsQ/2FZwMbt52n3pUNmSvfLyacmJ1nZy2LDTIXAbRXgk561x4='

def ZX_br_create_team(key, iv, game_version='1.132.21', region='BD'):
    reg = str(region or 'BD').upper()
    fields = {1: 1, 2: {2: bytes.fromhex('01'), 3: 1, 4: 3, 5: 'en', 8: [{1: 'IDC2', 3: reg}, {1: 'IDC3', 3: reg}, {1: 'IDC1', 3: reg}], 9: 2, 10: bytes.fromhex('01090a0b1219202729'), 11: 1, 13: 1, 14: {1: _BRR_14_1, 2: 181, 3: bytes.fromhex(_BRR_14_3), 4: 'vYY]', 6: 12, 7: bytes.fromhex(_BRR_14_7), 8: str(game_version or '1.132.21'), 9: 6, 10: 1, 11: b'\x03' + _BRR_14_11.encode()}, 19: 329, 21: bytes.fromhex('374f521955'), 24: OB55_MAP_RESOURCES}}
    return ZX_br_create_packet(ZX_br_create_proto(fields).hex(), _ZX_br_prefix(reg), key, iv)

def ZX_br_create_proto(fields):
    return create_proto(fields)

def ZX_br_create_packet(hex_data, prefix, key, iv):
    return create_packet(hex_data, prefix, key, iv)

def _ZX_br_prefix(region='BD'):
    reg = str(region).upper() if region else 'BD'
    if reg == 'IND':
        return '0514'
    if reg == 'BD':
        return '0519'
    return '0515'

def ZX_br_join_match(account_id, group_id, key, iv, region='BD', game_version='1.132.21'):
    reg = str(region or 'BD').upper()
    fields = {1: 4, 2: {1: int(account_id), 3: int(account_id), 4: bytes.fromhex('0107090a0b120f19202729'), 8: 1, 9: {1: '08FBA33B0522052002041B0222220007000C00010004000547E265AE1080779546762514110104076fa2e8770e748c3f6a68ed75000000ff08080500cacfa16d', 2: 235, 3: {14: 80, 11: 86}, 4: '{Y\\R', 6: 13, 7: {2: 4}, 8: str(game_version), 9: 2, 10: 1, 11: '0362625351'}, 10: str(group_id), 11: {1: 'IDC3', 2: 107, 3: reg}, 13: 'en', 16: '374f5219', 20: {1: 21}, 23: 'a_6534489873065906362', 24: 'https://dl-sg-production.freefiremobile.com/', 27: {1: 2, 2: 4}}}
    return ZX_br_create_packet(ZX_br_create_proto(fields).hex(), _ZX_br_prefix(reg), key, iv)

def ZX_br_start_match(account_id, key, iv, region='BD'):
    reg = str(region or 'BD').upper()
    fields = {1: 9, 2: {1: int(account_id), 7: {1: 'IDC3', 2: 410, 3: reg}}}
    return ZX_br_create_packet(ZX_br_create_proto(fields).hex(), _ZX_br_prefix(reg), key, iv)

def ZX_br_get_team(account_id, key, iv):
    return ZX_br_create_packet(ZX_br_create_proto({1: 72, 2: {1: int(account_id)}}).hex(), '0515', key, iv)
ZX_create_team = ZX_br_create_team
ZX_create_proto = ZX_br_create_proto
ZX_create_packet = ZX_br_create_packet
_ZX_br_prefix = _ZX_br_prefix
ZX_join_match = ZX_br_join_match
ZX_start_match = ZX_br_start_match
ZX_get_team = ZX_br_get_team
_REAL_CLIENT_PROFILE = {8: 'Android OS 14 / API-34 (UP1A.231005.007/E135FXXSEEZE2)', 9: 'Handheld', 12: 1672, 13: 750, 14: '338', 15: 'ARMv7 VFPv3 NEON | 2002 | 8', 16: 3702, 17: 'Mali-G52', 18: 'OpenGL ES 3.2 v1.r38p1-01bet0-mbs2v41_0.6d20ec041e51b2f2d25dfc265586ebe8', 24: 'Handheld', 25: 'samsung SM-E135F', 57: '7428b253defc164018c604a1ebbfebdf', 60: 52037, 61: 5355, 62: 3723, 63: 3, 64: 5483, 65: 52037, 66: 5483, 67: 52037, 74: '/data/app/~~yACsV8QOk9OexgajWQP30A==/com.dts.freefireth-Bi_wPVrrhYM2nYncc29q7Q==/lib/arm', 77: '7428b253defc164018c604a1ebbfebdf|/data/app/~~yACsV8QOk9OexgajWQP30A==/com.dts.freefireth-Bi_wPVrrhYM2nYncc29q7Q==/base.apk', 90: 'Khulna', 91: 'D', 94: 'KqsHT3Yeqo3RLRl8efNiL3aL/1SHwlSrtK0DwNAqdkNBQz70TeVy+icaIwuR3UK4b65Uf3IG5xBFEv0uu+jQZI+rOYCmNCsXjJT4QcZaYgoaaUGG', 96: '{"cur_rate":null,"support_etc2":false}', 104: 53792, 105: 1, 106: 'https://dl-bs.ggpolarbear.com/live/ABHotUpdates/|https://core-bs.ggpolarbear.com/live/ABHotUpdates/|6b2078db9d22dd98f8e9386a39af8462', 107: DEFAULT_VERCFG_SIGN}

def _pb_encode_ordered(fields: Dict[int, Any]) -> bytes:
    buf = bytearray()
    for num in sorted((int(k) for k in fields.keys())):
        val = fields[num] if num in fields else fields.get(str(num))
        if val is None:
            continue
        if isinstance(val, bool):
            val = int(val)
        if isinstance(val, int):
            buf.extend(_pb_varint(num, val))
        elif isinstance(val, (bytes, bytearray)):
            buf.extend(_pb_length(num, bytes(val)))
        else:
            buf.extend(_pb_length(num, str(val)))
    return bytes(buf)
_FIELD_102_BYTES = bytes.fromhex('4503454457550c0766')

def _build_real_login_fields(access_token, open_id, platform, client_version, dev=None, lang_code='en', region='BD') -> Dict[int, Any]:
    plat_str = str(platform)
    plat_int = int(platform) if str(platform).isdigit() else 4
    reg = str(region or 'BD').upper()
    f = dict(_REAL_CLIENT_PROFILE)
    f[107] = _VERCFG_SIGN_CACHE.get(reg, DEFAULT_VERCFG_SIGN)
    if isinstance(dev, dict):
        if dev.get('system_software'):
            f[8] = str(dev['system_software'])
        if dev.get('screen_width'):
            try:
                f[12] = int(dev['screen_width'])
            except Exception:
                pass
        if dev.get('screen_height'):
            try:
                f[13] = int(dev['screen_height'])
            except Exception:
                pass
        if f.get(12, 0) < f.get(13, 0):
            f[12], f[13] = (f[13], f[12])
        if dev.get('screen_dpi'):
            f[14] = str(dev['screen_dpi'])
        if dev.get('processor_details'):
            f[15] = str(dev['processor_details'])
        if dev.get('memory'):
            try:
                f[16] = int(dev['memory'])
            except Exception:
                pass
        if dev.get('gpu_renderer'):
            f[17] = str(dev['gpu_renderer'])
        if dev.get('gpu_version'):
            f[18] = str(dev['gpu_version'])
        if dev.get('model'):
            br = str(dev.get('brand') or '').strip()
            md = str(dev['model']).strip()
            f[25] = md if not br or md.lower().startswith(br.lower()) else f'{br} {md}'
    is_arm64 = 'ARM64' in str(f.get(15, '')).upper()
    f.update({3: str(datetime.now())[:-7], 4: 'free fire', 5: 1 if plat_str in ('1', '4') else plat_int, 7: str(client_version or '1.132.21'), 11: 'CarrierDataNetwork', 19: (dev or {}).get('unique_device_id') or f'Google|{uuid.uuid4()}', 20: (dev or {}).get('client_ip') or '103.145.112.210', 21: lang_code, 22: str(open_id), 23: plat_str, 26: reg, 29: str(access_token), 30: 1, 42: 'Cellular', 73: 3 if is_arm64 else 2, 74: '/data/app/~~yACsV8QOk9OexgajWQP30A==/com.dts.freefireth-Bi_wPVrrhYM2nYncc29q7Q==/lib/' + ('arm64' if is_arm64 else 'arm'), 76: 1, 78: 3, 79: 2 if is_arm64 else 1, 81: '64' if is_arm64 else '32', 83: '2019121229', 86: 'OpenGLES2', 87: 8191, 88: plat_int, 92: random.randint(8000, 18000), 93: 'android', 95: 111107, 97: 1, 98: 1, 99: plat_str, 100: plat_str, 102: _FIELD_102_BYTES, 103: 1})
    return f

def _mini_random_ip(region="BD"):
    if str(region).upper() in ("IND", "IN"):
        a, b = random.choice([(27, 56), (27, 61), (49, 36), (106, 200), (157, 48), (223, 178)])
    else:
        a, b = random.choice([(42, 0), (59, 152), (103, 108), (103, 230), (118, 179), (27, 147)])
    return f"{a}.{b}.{random.randint(1, 254)}.{random.randint(2, 253)}"

async def get_server_time_async():
    from datetime import timezone
    try:
        r = await client.head("https://www.google.com", timeout=3.0)
        sd = r.headers.get("Date")
        if sd:
            dt = datetime.strptime(sd, "%a, %d %b %Y %H:%M:%S GMT")
            return int(dt.replace(tzinfo=timezone.utc).timestamp()), dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        pass
    return int(time.time()), time.strftime("%Y-%m-%d %H:%M:%S")

_NEW_DEVICE_NAMES = [
    "samsung SM-S918B",
    "samsung SM-S908B",
    "OnePlus CPH2449",
    "Xiaomi 2210132G",
    "Google Pixel 7 Pro",
    "Nothing A065",
]

_NEW_ANDROID_OS = [
    "Android OS 11 / API-30 (RP1A.200720.012)",
    "Android OS 12 / API-31 (SP1A.210812.016)",
    "Android OS 13 / API-33 (TP1A.220624.014)",
    "Android OS 14 / API-34 (UP1A.231005.007)",
    "Android OS 15 / API-35 (AP3A.240905.015.A2)",
]

def _build_zx_login_dict(access_token, open_id, ts_str, rand_ad_id, rand_ip,
                             region="BD", client_ver=None):
    reg = str(region or "BD").upper()
    chosen_device = random.choice(_NEW_DEVICE_NAMES)
    chosen_os = random.choice(_NEW_ANDROID_OS)
    ZX_A9X = {}

    if reg in ("IND", "IN"):
        ZX_A9X[3] = ts_str
        ZX_A9X[4] = "free fire"
        ZX_A9X[5] = 1
        ZX_A9X[7] = str(client_ver or "1.134.21")
        ZX_A9X[8] = chosen_os
        ZX_A9X[9] = "Handheld"
        ZX_A9X[10] = "WIFI"
        ZX_A9X[11] = "WIFI"
        ZX_A9X[12] = 1610
        ZX_A9X[13] = 720
        ZX_A9X[14] = "272"
        ZX_A9X[15] = "ARM64 FP ASIMD AES | 5606 | 8"
        ZX_A9X[16] = 7659
        ZX_A9X[17] = "Adreno (TM) 610"
        ZX_A9X[18] = "OpenGL ES 3.2 V@0615.98 (GIT@0c393b63cf, I94e2bd5684, 1746191168) (Date:05/02/25)"
        ZX_A9X[19] = rand_ad_id
        ZX_A9X[20] = rand_ip
        ZX_A9X[21] = "en"
        ZX_A9X[22] = str(open_id)
        ZX_A9X[23] = "4"
        ZX_A9X[24] = "Handheld"
        ZX_A9X[25] = chosen_device
        ZX_A9X[26] = "IND"
        ZX_A9X[29] = str(access_token)
        ZX_A9X[30] = 1
        ZX_A9X[41] = "WIFI"
        ZX_A9X[42] = "WIFI"
        ZX_A9X[57] = "7428b253defc164018c604a1ebbfebdf"
        ZX_A9X[60] = 105308
        ZX_A9X[61] = 71063
        ZX_A9X[62] = 2425
        ZX_A9X[64] = 71191
        ZX_A9X[65] = 105308
        ZX_A9X[66] = 71191
        ZX_A9X[67] = 105308
        ZX_A9X[73] = 3
        ZX_A9X[74] = "/data/app/~~TLO6Vcw_gTgruDm7-RlXBw==/com.garena.game.ffi-xLdrCd1_-yHt8gZWu5hoYw==/lib/arm64"
        ZX_A9X[76] = 3
        ZX_A9X[77] = "dd9d4c174e0472d34b7fd34bd5924bc9|/data/app/~~TLO6Vcw_gTgruDm7-RlXBw==/com.garena.game.ffi-xLdrCd1_-yHt8gZWu5hoYw==/base.apk"
        ZX_A9X[78] = 3
        ZX_A9X[79] = 2
        ZX_A9X[81] = "64"
        ZX_A9X[83] = "2019121269"
        ZX_A9X[86] = "OpenGLES2"
        ZX_A9X[87] = 4095
        ZX_A9X[88] = 4
        ZX_A9X[92] = 23280
        ZX_A9X[93] = "android"
        ZX_A9X[94] = "KqsHT0cG8J6T3KEYS5LdBYzcF7/3nDqu2jkhBqo5qOU5dHm1PoLlrhou3p5Rei7YKosANKYYDfUDguXUGUyDaZPlgPtHI8h/8YUY6YVDwfkg1fQf"
        ZX_A9X[95] = 111207
        ZX_A9X[96] = '{"cur_rate":[60,90,120],"support_etc2":false}'
        ZX_A9X[97] = 1
        ZX_A9X[99] = "4"
        ZX_A9X[100] = "4"
        ZX_A9X[104] = 35985
        ZX_A9X[105] = 1
        ZX_A9X[106] = "https://dl-tata.freefireind.in/live/ABHotUpdates/|https://core-tata.freefireind.in/live/ABHotUpdates/|ac2c27398b1d5d95a4b6b6e04fa94066"
        ZX_A9X[107] = "1.1686d744a88f55b9"
    else:
        ZX_A9X[3] = ts_str
        ZX_A9X[4] = "free fire"
        ZX_A9X[5] = 1
        ZX_A9X[7] = str(client_ver or "1.132.21")
        ZX_A9X[8] = chosen_os
        ZX_A9X[9] = "Handheld"
        ZX_A9X[10] = "WIFI"
        ZX_A9X[11] = "WIFI"
        ZX_A9X[12] = 1610
        ZX_A9X[13] = 720
        ZX_A9X[14] = "272"
        ZX_A9X[15] = "ARM64 FP ASIMD AES | 5606 | 8"
        ZX_A9X[16] = 7659
        ZX_A9X[17] = "Adreno (TM) 610"
        ZX_A9X[18] = "OpenGL ES 3.2 V@0615.98 (GIT@0c393b63cf, I94e2bd5684, 1746191168) (Date:05/02/25)"
        ZX_A9X[19] = rand_ad_id
        ZX_A9X[20] = rand_ip
        ZX_A9X[21] = "en"
        ZX_A9X[22] = str(open_id)
        ZX_A9X[23] = "4"
        ZX_A9X[24] = "Handheld"
        ZX_A9X[25] = chosen_device
        ZX_A9X[26] = "BD"
        ZX_A9X[29] = str(access_token)
        ZX_A9X[30] = 1
        ZX_A9X[41] = "WIFI"
        ZX_A9X[42] = "WIFI"
        ZX_A9X[57] = "7428b253defc164018c604a1ebbfebdf"
        ZX_A9X[60] = 105308
        ZX_A9X[61] = 71075
        ZX_A9X[62] = 2425
        ZX_A9X[64] = 71203
        ZX_A9X[65] = 105308
        ZX_A9X[66] = 71203
        ZX_A9X[67] = 105308
        ZX_A9X[73] = 2
        ZX_A9X[74] = "/data/app/~~vedwAbbHwtiShSYZg7WYSg==/com.dts.freefireth-wUl0d9zHDdl9ByuesHW2xQ==/lib/arm64"
        ZX_A9X[76] = 1
        ZX_A9X[77] = "b8e0cd5e295eee42f5860d3c86e483dd|/data/app/~~vedwAbbHwtiShSYZg7WYSg==/com.dts.freefireth-wUl0d9zHDdl9ByuesHW2xQ==/base.apk"
        ZX_A9X[78] = 3
        ZX_A9X[79] = 2
        ZX_A9X[81] = "64"
        ZX_A9X[83] = "2019121229"
        ZX_A9X[85] = 3
        ZX_A9X[86] = "OpenGLES2"
        ZX_A9X[87] = 4095
        ZX_A9X[88] = 4
        ZX_A9X[92] = 10123
        ZX_A9X[93] = "android"
        ZX_A9X[94] = "KqsHT/JBfwCTDMrgzKaDGNvGCbzfv1uZ2UygUeRU+Tgdrz78N42mIyaTLaKXIJ2Wx1WsVrUvLhxBcq2OO0dMoVwxYeruFFxb/8ByahXQZzVgE5Vq"
        ZX_A9X[95] = 111207
        ZX_A9X[96] = '{"cur_rate":[60,90,120],"support_etc2":false}'
        ZX_A9X[97] = 1
        ZX_A9X[99] = "4"
        ZX_A9X[100] = "4"
        ZX_A9X[102] = bytes.fromhex("43014246555d055663")
        ZX_A9X[103] = 1
        ZX_A9X[104] = 49863
        ZX_A9X[105] = 1
        ZX_A9X[106] = "https://dl-bs.ggpolarbear.com/live/ABHotUpdates/|https://core-bs.ggpolarbear.com/live/ABHotUpdates/|ac2c27398b1d5d95a4b6b6e04fa94066"
        ZX_A9X[107] = "1.7808b26c4b1c200c"

    return ZX_A9X

async def get_payload(access_token, open_id, platform, version,
                      lang_code="en", region="ID", uid_hint=None):
    _, server_time_str = await get_server_time_async()
    reg = str(region or "BD").upper()
    dev = get_device_for_account(str(uid_hint or open_id))
    rand_ip = dev.get("client_ip") or _mini_random_ip(reg)
    rand_ad_id = dev.get("unique_device_id") or f"Google|{uuid.uuid4()}"
    ZX_A9X = _build_zx_login_dict(
        access_token, open_id, server_time_str, rand_ad_id, rand_ip,
        region=reg, client_ver=version,
    )
    enc_payload = bytes.fromhex(encrypt_aes(create_proto(ZX_A9X).hex()))
    return enc_payload, enc_payload

async def build_majorlogin_payload(open_id, access_token, platform, client_version, dev, region='BD'):
    try:
        f = _build_real_login_fields(access_token, open_id, platform, client_version, dev=dev, region=region)
        return encrypt_api_bytes(_pb_encode_ordered(f))
    except Exception as e:
        print_error(f'build_majorlogin_payload: {e}')
        return None

async def gl_major_login(payload, login_url, release_version):
    url = f"{login_url.rstrip('/')}/MajorLogin"
    req_headers = {'Host': 'loginbp.ppmainecoonghj.com', 'Accept': '*/*', 'Accept-Encoding': 'deflate, gzip', 'Authorization': 'Bearer ', 'Content-Type': 'application/x-www-form-urlencoded', 'ReleaseVersion': f'{release_version}', 'User-Agent': 'UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)', 'X-GA': 'v1 1', 'X-GA-SV': str(int(time.time())), 'X-Unity-Version': '2018.4.12f1'}
    try:
        import aiohttp, ssl
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        conn = aiohttp.TCPConnector(family=socket.AF_INET, ssl=ssl_context)
        async with aiohttp.ClientSession(connector=conn, timeout=aiohttp.ClientTimeout(total=15)) as session:
            async with session.post(url, headers=req_headers, data=payload) as response:
                response_content = await response.read()
                print_info(f'MAJOR-LOGIN status={response.status} len={len(response_content)}')
                if _check_majorlogin_ban(None, response_content):
                    return 'BANNED'
                if response.status != 200 or len(response_content) < 40:
                    return None
                best = None
                best_score = -1
                best_off = 0
                for offset in [0, 64, 48, 32, 80, 16, 128, 8, 96, 60, 56, 40, 24, 20, 12, 4]:
                    if offset >= len(response_content):
                        continue
                    cb = response_content[offset:]
                    cand = None
                    try:
                        cand = decode_protobuf_dict(cb)
                    except Exception:
                        cand = None
                    if not cand:
                        try:
                            c2 = decode_protobuf_2(cb)
                            if c2:
                                cand = {str(k): {'data': v} for k, v in c2.items()}
                        except Exception:
                            cand = None
                    if not cand:
                        continue
                    keys = set(cand.keys())
                    has_jwt = '8' in keys or 8 in keys
                    has_url = '10' in keys or 10 in keys
                    score = len(cand) + (100 if has_jwt else 0) + (50 if has_url else 0)
                    if score > best_score:
                        best = cand
                        best_score = score
                        best_off = offset
                    if has_jwt and has_url:
                        break
                if not best or ('8' not in best and 8 not in best):
                    version_config_invalidate()
                    return None
                best['__RAW_HEX__'] = response_content.hex()
                best['__OFFSET__'] = best_off
                return best
    except Exception as e:
        print_error(f'MAJOR-LOGIN {e}')
        return None

async def gl_get_login_data(payload, jwt_token, server_url, release_version):
    url = f"{server_url.rstrip('/')}/GetLoginData"
    _host = server_url.replace('https://', '').replace('http://', '').split('/')[0] or 'clientbp.ppmainecoonghj.com'
    hdrs = {'Host': _host, 'Accept': '*/*', 'Accept-Encoding': 'deflate, gzip', 'Authorization': f'Bearer {jwt_token}', 'Content-Type': 'application/x-www-form-urlencoded', 'ReleaseVersion': f'{release_version}', 'User-Agent': 'UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)', 'X-GA': 'v1 1', 'X-GA-SV': str(int(time.time())), 'X-Unity-Version': '2018.4.12f1'}
    try:
        import aiohttp, ssl
        ssl_ctx = ssl.create_default_context()
        ssl_ctx.check_hostname = False
        ssl_ctx.verify_mode = ssl.CERT_NONE
        conn = aiohttp.TCPConnector(family=socket.AF_INET, ssl=ssl_ctx)
        async with aiohttp.ClientSession(connector=conn, timeout=aiohttp.ClientTimeout(total=10)) as s:
            async with s.post(url, headers=hdrs, data=payload) as r:
                if r.status != 200:
                    return None
                content = await r.read()
                for off in [0, 64, 48, 32, 80, 16, 128, 8, 96]:
                    if off >= len(content):
                        continue
                    try:
                        from protobuf_decoder.protobuf_decoder import Parser
                        c = {str(f.id): f for f in Parser().parse(content[off:])}
                        if c and len(c) >= 3:
                            return c
                    except Exception:
                        pass
        return None
    except Exception:
        return None

def _check_majorlogin_ban(proto, raw_bytes: bytes=b'') -> bool:
    _BAN_STATUS = {2, 3, 8, 9, 10, 14, 15}
    status = getattr(proto, 'status', None) or getattr(proto, 'error_code', None)
    if status in _BAN_STATUS:
        return True
    _BAN_WORDS = ('protection bypass', 'ban', 'suspend', 'frozen', 'terminat', 'block', 'disabled', 'restricted')
    msg = str(getattr(proto, 'error_msg', '') or getattr(proto, 'msg', '') or '').lower()
    if any((w in msg for w in _BAN_WORDS)):
        return True
    if raw_bytes:
        low_raw = raw_bytes.decode('latin1', errors='ignore').lower()
        if any((w in low_raw for w in ('protection bypass', 'suspended', 'account banned', 'frozen'))):
            return True
    return False

async def send_majorlogin(data, release_version, server_url):
    try:
        url = f'{server_url}MajorLogin' if server_url.endswith('/') else f'{server_url}/MajorLogin'
        hdrs = headers.copy()
        hdrs['ReleaseVersion'] = str(release_version)
        hdrs['X-GA-SV'] = str(int(time.time()))
        hdrs['Host'] = 'loginbp.ppmainecoonghj.com'
        r = await client.post(url, headers=hdrs, data=data)
        if r.status_code != 200:
            print_error(f'[MAJORLOGIN] HTTP {r.status_code}')
            return None
        c = r.content
        if _check_majorlogin_ban(None, c):
            return 'BANNED'
        if len(c) < 40:
            return None
        for off in [0, 64] + list(range(128)):
            try:
                m = thunderFF_pb2.MajorLoginRes()
                m.ParseFromString(c[off:])
                if _check_majorlogin_ban(m, c):
                    return 'BANNED'
                if m.region and m.token:
                    return m
            except Exception:
                continue
        version_config_invalidate()
        return None
    except Exception as e:
        print_error(f'[MAJORLOGIN] {e}')
        if 'DecodeError' in repr(e):
            version_config_invalidate()
        return None

async def send_getlogin(data, base_url, token, release_version):
    try:
        url = f"{base_url.rstrip('/')}/GetLoginData"
        hdrs = headers.copy()
        hdrs['ReleaseVersion'] = release_version
        hdrs['X-GA-SV'] = str(int(time.time()))
        hdrs['Authorization'] = f'Bearer {token}'
        try:
            from urllib.parse import urlparse as _urlp
            hdrs['Host'] = _urlp(base_url).hostname or 'clientbp.ppmainecoonghj.com'
        except Exception:
            hdrs['Host'] = 'clientbp.ppmainecoonghj.com'
        r = await client.post(url, headers=hdrs, data=data)
        if r.status_code != 200:
            return None
        c = r.content
        rp = thunderFF_pb2.GetLoginDataRes()
        ok = False
        try:
            rp.ParseFromString(c)
            if rp.functional_addrs or rp.informational_addrs:
                ok = True
        except Exception:
            pass
        if not ok:
            for off in range(min(128, len(c))):
                try:
                    cand = thunderFF_pb2.GetLoginDataRes()
                    cand.ParseFromString(c[off:])
                    if cand.functional_addrs or cand.informational_addrs:
                        rp = cand
                        break
                except Exception:
                    continue
        dd = {}
        try:
            man = _decode_proto_manual(c)
            if man:
                dd = {str(k): {'data': v} for k, v in man.items()}
            else:
                parsed = Parser().parse(c.hex())
                dd = await parse_results(parsed)
        except Exception:
            pass
        return (rp, dd)
    except Exception:
        return None

async def send_ping(account_id, token, release_version, ping_url=None):
    try:
        try:
            acc = int(account_id)
        except Exception:
            acc = 0
        now_ms = int(time.time() * 1000)
        payload = struct.pack('<Q', acc & 18446744073709551615) + struct.pack('<Q', now_ms & 18446744073709551615)
        req_id = secrets.token_urlsafe(18)[:22]
        hdrs = {'accept': '*/*', 'accept-encoding': 'deflate, gzip', 'authorization': f'Bearer {token}', 'content-type': 'application/x-www-form-urlencoded', 'releaseversion': release_version, 'user-agent': 'UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)', 'x-ga': 'v1 1', 'x-unity-version': '2018.4.12f1'}
        r = await client.post(str(ping_url or PING_URL), headers=hdrs, content=payload, timeout=PING_TIMEOUT)
        return r.status_code == 200
    except Exception:
        return False

async def ping_worker(account_id, token, release_version, region='ID', ping_url=None):
    if not ENABLE_HTTP_PING:
        return
    _purl = str(ping_url or PING_URL)
    uid_str = str(account_id)
    ok_count = 0
    fails = 0
    try:
        await asyncio.sleep(5.0 + random.uniform(0, 2.0))
        while True:
            ok = await send_ping(uid_str, token, release_version, _purl)
            if ok:
                ok_count += 1
                fails = 0
                if DEBUG_TEAM_PACKETS and ok_count % 10 == 0:
                    print_info(f'[PING] {uid_str} OK total={ok_count}')
            else:
                fails += 1
                if DEBUG_TEAM_PACKETS and fails <= 3:
                    print_warning(f'[PING] {uid_str} fail #{fails}')
            await asyncio.sleep(max(5.0, PING_INTERVAL + random.uniform(-3.0, 3.0)))
    except asyncio.CancelledError:
        pass
    finally:
        if DEBUG_TEAM_PACKETS:
            print_info(f'[PING] Stopped {uid_str} OK={ok_count}')

async def build_tcp_startup_packet(account_id, token, server_time, key, iv, region='ID', typ='OnLine'):
    if isinstance(key, str) and key:
        try:
            key = bytes.fromhex(key)
        except Exception:
            key = AES_KEY
    elif isinstance(key, dict) and '__bytes_hex__' in key:
        try:
            key = bytes.fromhex(key['__bytes_hex__'])
        except Exception:
            key = AES_KEY
    elif not isinstance(key, (bytes, bytearray)):
        key = AES_KEY
    if isinstance(iv, str) and iv:
        try:
            iv = bytes.fromhex(iv)
        except Exception:
            iv = AES_IV
    elif isinstance(iv, dict) and '__bytes_hex__' in iv:
        try:
            iv = bytes.fromhex(iv['__bytes_hex__'])
        except Exception:
            iv = AES_IV
    elif not isinstance(iv, (bytes, bytearray)):
        iv = AES_IV
    uid_hex = f'{int(account_id):016x}'
    ts_hex = f'{int(server_time):08x}'
    enc = (await aes_encrypt(token.encode(), key, iv)).hex()
    enc_len = f'{len(enc) // 2:08x}'
    reg = str(region).upper() if region else 'BD'
    if typ == 'OnLine':
        pfx = '7219' if reg in ('ID', 'BD') else '7214' if reg == 'IND' else '7215'
        return f'{pfx}{uid_hex}{ts_hex}00000000{enc_len}{enc}'
    pfx = '9219' if reg in ('ID', 'BD') else '9214' if reg == 'IND' else '9215'
    return f'{pfx}{uid_hex}{ts_hex}{enc_len}{enc}'

async def send_keep_alive(region='BD'):
    try:
        reg = str(region).upper() if region else 'BD'
        return bytes.fromhex('0219' if reg in ('ID', 'BD') else '0214' if reg == 'IND' else '0215')
    except Exception:
        return bytes.fromhex('0219')
BR_HEX = '080112800a0a010110013a110a044944433110aa011a064555524f50453a100a044944433210311a064555524f504540014a0801090a0b1219202758016291090a8001303838463832424630324139363736373032303130313030303030303030303030303031363030303130303135303030323232463937454545304630303030303034363736323531343030303030303030303030303030303030303030303030303030303030303030303030303066663030303030303030636163666131366410241afb02735d5e571400024a775d45414d1a041b1c001f11010449715f4243481a001e1d071c1703004b1a4066785c524570735c51486775421b5c5a4c07504042685a63610816054e19025e75196001477c015165406370195f5547404e4550640103020f1304064863754268676c755f65576e40467e5f0a417a4701026d675d6e73670b1108495a4c6a0b78470b740065645e525a057258425f584a447d4e6759440c11044e7c596d7f4b625f7d04055a47505c4e1d6b5b4107447d7201057d7f0f14084e430457674f7e517d72015172415d027473577c4d615f79535256780911030f4d5e027a797f614165067806505d53777750475e75064257076500460817014e741e7e5078487e7a7c465e7669767153497064605a7376677773550d160148037e18675966787f4c42607a645f577e7b441b460776026b18685d0b110205490060020f70676175654674706671797f41067346677c4e06585e780f15074c57047b40517075415f6364027259674b5b0166407f7340600407770a22047a5d5c52300b3a0a167305067162727516134208312e3133302e3232480350015ae90403626253513635686e556f4e36416456324b796f566c636f477776484f624e56526c4d727073504b4f43654177616848494176795556497273743752737149734a7a786b3247525268377a2f637664626d504f6a73552f79626d38547a4c69586d2f474351696d494b53486833447955726f39515152756c34545350626d6d624b7949565937545671577059455372323646572f59624578507338514f706d317372785455736c30796a434144444d4f34616a654b615753366361496c554b4963797a494e396d52516f715277687939797257476d337a644345337a6a61436f492f5a585233656f65365a42647a64677654636b6b665733356e4d4c6a6a565072564b6433523172756174394e50514150724a5546627859696c4c5a3859707336654d5447666b6649793574666a526c314d4648706b51774c6373374439656378566c41636f374e664f6d2b30654756466c4434744478706771385533595973587645384842502f70666c767a737138316a32524f4d7857437556445442492f684735625462773166456e4249725162762b636144775147696f74554e316d4c4b77734379456f4766706746614251457645672b736a764c4c78704743334c304a5344532f74526169504354553344374e6249306547516651622f5a466f4c36455630775a324d6f583932414c572f5049752f56634663584e70596b356f7966326151416a536971486a2f363276354843644f525551303578754e6171795251625653704654303137655237675255636b4966366c6f447476342b514e4a4670766d74757077707774396a5a5974437a4b56743657726d6e36785837706658456251555434684f3758a201050803108703a201050804108103a20105080510c001a20105081d10cc01a2010408161078a20105080e10af01a201020815'

async def start_game_battle_royale(region, client_version, writer, key, iv):
    packet = bytes.fromhex(BR_HEX)
    try:
        proto = ff_proto.StartMatch()
        proto.ParseFromString(packet)
        if hasattr(proto.main, 'region_list') and len(proto.main.region_list) > 0:
            proto.main.region_list[0].region = region
            if len(proto.main.region_list) > 1:
                proto.main.region_list[1].region = region
        if hasattr(proto.main, 'client_version'):
            proto.main.client_version.remote_version = client_version
        packet = proto.SerializeToString()
    except Exception:
        pass
    enc = (await aes_encrypt(packet, key, iv)).hex()
    plen = len(enc) // 2
    hl = hex(plen)[2:]
    hl = hl if len(hl) > 1 else '0' + hl
    reg = str(region).upper() if region else 'BD'
    pfx = '031900' if reg in ('BD', 'ID') else '031400' if reg == 'IND' else '031500'
    final = pfx + '0' * (6 - len(hl)) + hl + enc
    writer.write(bytes.fromhex(final))
    await writer.drain()
    print_info(f'[BR] search sent ({plen}B) R={reg}')

def _udp_send(loop, sock_or_transport, data: bytes, addr):
    if hasattr(sock_or_transport, 'sendto') and (not isinstance(sock_or_transport, socket.socket)):
        sock_or_transport.sendto(data, addr)
        return None
    return loop.sock_sendto(sock_or_transport, data, addr)

def _sync_has_ssan_zig(n):
    z = n << 1 & 18446744073709551615
    out = bytearray()
    while z >= 128:
        out.append(z & 127 | 128)
        z >>= 7
    out.append(z)
    return bytes(out)

async def has_ssan_zig(n):
    return _sync_has_ssan_zig(n)

def _uleb_raw(n):
    out = bytearray()
    while True:
        b = n & 127
        n >>= 7
        if n:
            out.append(b | 128)
        else:
            out.append(b)
            break
    return bytes(out)
_ULEB_SMALL = tuple((_uleb_raw(i) for i in range(4096)))

def _sync_uleb_encode(n):
    if 0 <= n < 4096:
        return _ULEB_SMALL[n]
    return _uleb_raw(n)

async def uleb_encode(n):
    return _sync_uleb_encode(n)

def _sync_zigzag_encode_signed(n):
    try:
        n = int(n)
    except Exception:
        n = 0
    zz = n << 1 ^ n >> 63
    if zz < 0:
        zz = -zz
    out = bytearray()
    while True:
        b = zz & 127
        zz >>= 7
        if zz:
            b |= 128
        out.append(b)
        if not zz:
            break
    return bytes(out)

async def zigzag_encode_signed(n):
    return _sync_zigzag_encode_signed(n)

def _sync_tea_enc(v0, v1, k0, k1, k2, k3):
    s = 0
    delta = _DELTA
    for _ in range(_ROUNDS):
        s = s + delta & 4294967295
        v0 = v0 + ((v1 << 4 & 4294967295) + k0 & 4294967295 ^ v1 + s & 4294967295 ^ (v1 >> 5) + k1 & 4294967295) & 4294967295
        v1 = v1 + ((v0 << 4 & 4294967295) + k2 & 4294967295 ^ v0 + s & 4294967295 ^ (v0 >> 5) + k3 & 4294967295) & 4294967295
    return (v0, v1)

async def tea_enc(v0, v1, k0, k1, k2, k3):
    return _sync_tea_enc(v0, v1, k0, k1, k2, k3)

def _sync_tea_dec(v0, v1, k0, k1, k2, k3):
    delta = _DELTA
    s = delta * _ROUNDS & 4294967295
    for _ in range(_ROUNDS):
        v1 = v1 - ((v0 << 4 & 4294967295) + k2 & 4294967295 ^ v0 + s & 4294967295 ^ (v0 >> 5) + k3 & 4294967295) & 4294967295
        v0 = v0 - ((v1 << 4 & 4294967295) + k0 & 4294967295 ^ v1 + s & 4294967295 ^ (v1 >> 5) + k1 & 4294967295) & 4294967295
        s = s - delta & 4294967295
    return (v0, v1)

async def tea_dec(v0, v1, k0, k1, k2, k3):
    return _sync_tea_dec(v0, v1, k0, k1, k2, k3)

def _sync_tea_cbc_encrypt(padded, key_bytes):
    k0, k1, k2, k3 = struct.unpack_from('<4I', key_bytes, 0)
    n = len(padded)
    out = bytearray(n)
    unpack_2I = struct.unpack_from
    pack_2I = struct.pack_into
    pc0 = pc1 = 0
    pi0 = pi1 = 0
    delta = _DELTA
    rounds = _ROUNDS
    M = 4294967295
    for i in range(0, n, 8):
        p0, p1 = unpack_2I('<2I', padded, i)
        x0 = p0 ^ pc0
        x1 = p1 ^ pc1
        v0, v1 = (x0, x1)
        s = 0
        for _ in range(rounds):
            s = s + delta & M
            v0 = v0 + ((v1 << 4 & M) + k0 & M ^ v1 + s & M ^ (v1 >> 5) + k1 & M) & M
            v1 = v1 + ((v0 << 4 & M) + k2 & M ^ v0 + s & M ^ (v0 >> 5) + k3 & M) & M
        o0 = v0 ^ pi0
        o1 = v1 ^ pi1
        pack_2I('<2I', out, i, o0, o1)
        pc0, pc1 = (o0, o1)
        pi0, pi1 = (x0, x1)
    return bytes(out)

async def tea_cbc_encrypt(padded, key_bytes):
    return _sync_tea_cbc_encrypt(padded, key_bytes)

def _sync_tea_cbc_decrypt(body, key_bytes):
    k0, k1, k2, k3 = struct.unpack_from('<4I', key_bytes, 0)
    n = len(body)
    out = bytearray(n)
    unpack_2I = struct.unpack_from
    pack_2I = struct.pack_into
    pi0 = pi1 = 0
    pc0 = pc1 = 0
    delta = _DELTA
    rounds = _ROUNDS
    M = 4294967295
    s_init = delta * rounds & M
    for i in range(0, n, 8):
        b0, b1 = unpack_2I('<2I', body, i)
        v0 = b0 ^ pi0
        v1 = b1 ^ pi1
        s = s_init
        for _ in range(rounds):
            v1 = v1 - ((v0 << 4 & M) + k2 & M ^ v0 + s & M ^ (v0 >> 5) + k3 & M) & M
            v0 = v0 - ((v1 << 4 & M) + k0 & M ^ v1 + s & M ^ (v1 >> 5) + k1 & M) & M
            s = s - delta & M
        pack_2I('<2I', out, i, v0 ^ pc0, v1 ^ pc1)
        pc0, pc1 = (b0, b1)
        pi0, pi1 = (v0, v1)
    return bytes(out)

async def tea_cbc_decrypt(body, key_bytes):
    return _sync_tea_cbc_decrypt(body, key_bytes)

def _sync_build_padded(content):
    pad_len = (8 - (len(content) + 10) % 8) % 8
    return bytes([pad_len, 0, 0]) + b'\x00' * pad_len + content + b'\x00' * 7

async def build_padded(content):
    return _sync_build_padded(content)

def _sync_encode_header(layout, so, cmd, oid, flags, length, k, v80):
    out = bytearray()
    for code in layout:
        if code == 0:
            val = so
        elif code == 1:
            val = cmd
        elif code == 2:
            val = oid
        elif code == 3:
            val = flags
        else:
            val = length
        if _FIELD_SIZES[code] == 1:
            out.append(val & 255 ^ k)
        else:
            v = (val & 65535 ^ v80) & 65535
            out.append(v & 255)
            out.append(v >> 8 & 255)
    return bytes(out)

async def encode_header(layout, so, cmd, oid, flags, length, k, v80):
    return _sync_encode_header(layout, so, cmd, oid, flags, length, k, v80)

def _sync_crc7_buff(crc, buf):
    c = crc & 127
    tbl = CRC7_TABLE
    for b in buf:
        c = tbl[(c << 1 ^ b) & 255]
    return c & 127

async def crc7_buff(crc, buf):
    return _sync_crc7_buff(crc, buf)

def _sync_sv_frame(msg_key, layout, so, cmd, oid, flags, content, key, encrypted=True):
    k = key[0]
    v80 = (k << 8 | k) & 65535
    body = _sync_tea_cbc_encrypt(_sync_build_padded(content), key) if encrypted else content
    hdr = _sync_encode_header(layout, so, cmd, oid, flags, len(body), k, v80)
    pkt = bytearray(2 + len(hdr) + len(body))
    pkt[0] = msg_key
    pkt[2:2 + len(hdr)] = hdr
    pkt[2 + len(hdr):] = body
    pkt[1] = _sync_crc7_buff(0, memoryview(pkt)[2:]) & 127
    return bytes(pkt)

async def sv_frame(msg_key, layout, so, cmd, oid, flags, content, key, encrypted=True):
    return _sync_sv_frame(msg_key, layout, so, cmd, oid, flags, content, key, encrypted=encrypted)

def _sync_build_packet(msg_key, layout, so, cmd, oid, flags, content, key, encrypted=True):
    k = key[0]
    v80 = (k << 8 | k) & 65535
    body = _sync_tea_cbc_encrypt(_sync_build_padded(content), key) if encrypted else content
    hdr = _sync_encode_header(layout, so, cmd, oid, flags, len(body), k, v80)
    pkt = bytearray(2 + len(hdr) + len(body))
    pkt[0] = msg_key
    pkt[2:2 + len(hdr)] = hdr
    pkt[2 + len(hdr):] = body
    pkt[1] = _sync_crc7_buff(0, memoryview(pkt)[2:]) & 127
    return bytes(pkt)

async def build_packet(msg_key, layout, so, cmd, oid, flags, content, key, encrypted=True):
    return _sync_build_packet(msg_key, layout, so, cmd, oid, flags, content, key, encrypted=encrypted)
_LAYOUT_CACHE: Dict[str, Tuple[list, list]] = {}

def _sync_layouts_from_mask(mask):
    ms = str(mask).strip()
    cached = _LAYOUT_CACHE.get(ms)
    if cached is not None:
        return cached
    ru = [int(c) for c in ms]
    nr = [c for c in ru if c != 2]
    res = (ru, nr)
    if len(_LAYOUT_CACHE) < 1024:
        _LAYOUT_CACHE[ms] = res
    return res

async def layouts_from_mask(mask):
    return _sync_layouts_from_mask(mask)

def _sync_build_hello_packet(text, key, layout):
    data = text.encode('utf-8')
    if len(data) > 25:
        raise ValueError('too long')
    content = b'\x10\x00\x00\x00' + data + b'\x00' * (29 - 4 - len(data))
    k = key[0] if key else 10
    v80 = (k << 8 | k) & 65535
    layout = [int(c) for c in str(layout).strip()] if isinstance(layout, str) else list(layout)
    padded = _sync_build_padded(content)
    enc_body = _sync_tea_cbc_encrypt(padded, key)
    hdr = _sync_encode_header(layout, 1, 1, 0, 1, len(enc_body), k, v80)
    pkt = bytearray(2 + len(hdr) + len(enc_body))
    pkt[0] = 99
    pkt[2:2 + len(hdr)] = hdr
    pkt[2 + len(hdr):] = enc_body
    pkt[1] = _sync_crc7_buff(0, memoryview(pkt)[2:]) & 127
    return bytes(pkt).hex()

async def build_hello_packet(text, key, layout):
    return _sync_build_hello_packet(text, key, layout)

def _sync_classify(frame):
    cmd = frame['cmd']
    name = MESSAGE_ID_TO_NAME.get(cmd, f'UNKNOWN_{cmd}')
    if name == 'UDP_HELLO':
        return 'HELLO'
    if name == 'UDP_ACK':
        return 'ACK'
    if name == 'UDP_PING':
        return 'PING'
    if name == 'RUDP_JOIN_MATCH':
        return 'JOIN_MATCH'
    if name.startswith('RUDP_'):
        return name
    if name.startswith('UDP_'):
        return name
    return 'DATA'

async def classify(frame):
    return _sync_classify(frame)

def _sync_reply_for(frame, key, mask, ack_key=104, ping_key=109, hello_key=91, ack_style='short'):
    _, nr = _sync_layouts_from_mask(mask)
    typ = _sync_classify(frame)
    if typ == 'HELLO':
        if ack_style == 'echo':
            content = frame['content'] if frame['content'] else b'\x10\x00\x00\x00'
            return (typ, _sync_build_packet(hello_key, nr, 1, 1, None, 1, content, key))
        return (typ, _sync_build_packet(ack_key, nr, 0, 2, None, 1, b'\x01\x00', key))
    if typ == 'ACK':
        content = frame['content'] if frame['content'] else b'\x01\x00'
        return (typ, _sync_build_packet(ack_key, nr, 0, 2, None, 1, content, key))
    if typ == 'PING':
        c = frame['content']
        counter = c[:4] if len(c) >= 4 else c
        return (typ, _sync_build_packet(ping_key, nr, 0, 3, None, 0, counter + b'\x00\x00\x00', key, encrypted=False))
    if typ == 'JOIN_MATCH':
        return (typ, _sync_build_packet(ack_key, nr, 0, 2, None, 1, b'\x02\x00', key))
    return (typ, None)

async def reply_for(frame, key, mask, ack_key=104, ping_key=109, hello_key=91, ack_style='short'):
    return _sync_reply_for(frame, key, mask, ack_key=ack_key, ping_key=ping_key, hello_key=hello_key, ack_style=ack_style)
_PROC_T0 = time.monotonic()

async def keepalive_ping(sock, ip, port, key_bytes, mask, stop_event):
    nr = _sync_layouts_from_mask(mask)[1]
    ping_keys = [102, 109, 105, 108, 107, 110, 111, 112]
    loop = asyncio.get_running_loop()
    i = 0
    while not stop_event.is_set():
        pk = ping_keys[i % len(ping_keys)]
        counter = int((time.monotonic() - _PROC_T0) * 1000) + 120000 & 4294967295
        pkt = _sync_build_packet(pk, nr, 0, 3, None, 0, struct.pack('<I', counter) + b'\x00\x00', key_bytes, encrypted=False)
        try:
            res = _udp_send(loop, sock, pkt, (ip, port))
            if res is not None:
                await res
        except Exception:
            pass
        i += 1
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=bypass_packet_jitter(3.0, 0.4))
        except asyncio.TimeoutError:
            pass

def _sync_try_header(buf, layout, k, v80):
    off = 2
    n = len(buf)
    out = {}
    for code in layout:
        size = _FIELD_SIZES[code]
        if off + size > n:
            return None
        out[_FIELD_NAMES[code]] = buf[off] ^ k if size == 1 else ((buf[off] | buf[off + 1] << 8) ^ v80) & 65535
        off += size
    out['headerLen'] = off
    return out

async def try_header(buf, layout, k, v80):
    return _sync_try_header(buf, layout, k, v80)

def _sync_oicq_unpad(padded):
    if not padded or len(padded) < 8:
        return None
    if padded[-7:] != b'\x00\x00\x00\x00\x00\x00\x00':
        return None
    pad_len = padded[0] & 7
    s = 3 + pad_len
    e = len(padded) - 7
    return padded[s:e] if s < e else b''

async def oicq_unpad(padded):
    return _sync_oicq_unpad(padded)

def _sync_decode_packet(packet, key, mask=None, needed_cmds=None):
    data = bytes(packet) if isinstance(packet, (bytes, bytearray, memoryview)) else bytes.fromhex(packet)
    n = len(data)
    if n < 8:
        return None
    k = key[0]
    v80 = (k << 8 | k) & 65535
    crc_ok = None
    candidates = []
    if mask:
        ru, nr = _sync_layouts_from_mask(mask)
        layouts = (('RUDP', ru), ('nonRUDP', nr))
    else:
        layouts = [('RUDP', list(p)) for p in itertools.permutations([0, 1, 2, 3, 4])]
        layouts += [('nonRUDP', list(p)) for p in itertools.permutations([0, 1, 3, 4])]
    for kind, layout in layouts:
        f = _sync_try_header(data, layout, k, v80)
        if not f:
            continue
        if f['flags'] > 7 or f['sendOption'] > 7:
            continue
        if f['flags'] & 4:
            if f['headerLen'] + 3 > n:
                continue
            ack_ext = 3 + (data[f['headerLen'] + 2] ^ k)
        else:
            ack_ext = 0
        hdr_len = f['headerLen'] + ack_ext
        if hdr_len + f['length'] != n:
            continue
        cmd = f['cmd']
        if needed_cmds is not None:
            if cmd not in needed_cmds:
                return {'kind': kind, 'layout': layout, 'headerLen': hdr_len, 'msgKey': data[0], 'cmd': cmd, 'flags': f['flags'], 'sendOption': f['sendOption'], 'orderId': f.get('orderId'), 'length': f['length'], 'content': b'', 'crcOk': True, 'score': 2, 'total': n}
            if cmd == MSG_PLAYER_STATE_SYNC and (not f['flags'] & 1):
                flen = f['length']
                if flen < 16 or data[hdr_len] != 0 or data[hdr_len + 1] != 2:
                    return {'kind': kind, 'layout': layout, 'headerLen': hdr_len, 'msgKey': data[0], 'cmd': cmd, 'flags': f['flags'], 'sendOption': f['sendOption'], 'orderId': f.get('orderId'), 'length': flen, 'content': b'', 'crcOk': True, 'score': 2, 'total': n}
        if crc_ok is None:
            crc_ok = data[1] & 127 == _sync_crc7_buff(0, memoryview(data)[2:])
        body = data[hdr_len:hdr_len + f['length']]
        if f['flags'] & 1:
            if needed_cmds is not None and cmd not in needed_cmds:
                content = b''
            else:
                if len(body) < 8 or len(body) % 8 != 0:
                    continue
                padded = _sync_tea_cbc_decrypt(body, key)
                content = _sync_oicq_unpad(padded)
                if content is None:
                    continue
        else:
            content = body
        score = (1 if crc_ok else 0) + (1 if content is not None else 0)
        cand = {'kind': kind, 'layout': layout, 'headerLen': hdr_len, 'msgKey': data[0], 'cmd': cmd, 'flags': f['flags'], 'sendOption': f['sendOption'], 'orderId': f.get('orderId'), 'length': f['length'], 'content': content, 'crcOk': crc_ok, 'score': score, 'total': n}
        if mask and crc_ok:
            return cand
        candidates.append(cand)
    if not candidates:
        return None
    if len(candidates) > 1:
        candidates.sort(key=lambda c: c['score'], reverse=True)
    return candidates[0]

async def decode_packet(packet, key, mask=None):
    return _sync_decode_packet(packet, key, mask=mask)

async def build_match_startup_packets(token, udp_key, match_code, account_id, block_val, server_ip='', region='ID', client_version='1.132.21', client_version_code='2019121229', access_token='', mode_id=BR_MODE_ID, map_id=BR_MAP_ID, client_launch_ticks=None):
    token = token.strip()
    udp_key = bytes.fromhex(udp_key)
    match_code = [int(ch) for ch in str(match_code).strip()]
    thunder_jwt = token[:660] if len(token) > 660 else token
    sharma_jwt = token[660:] if len(token) > 660 else ''
    eth = thunder_jwt.encode() if isinstance(thunder_jwt, str) else thunder_jwt
    esh = sharma_jwt.encode() if isinstance(sharma_jwt, str) else sharma_jwt
    garena420 = _sync_has_ssan_zig(len(eth)) + eth
    reg = str(region).upper() if region else 'ID'
    if client_launch_ticks is None:
        client_launch_ticks = int((time.time() - random.uniform(25.0, 90.0)) * 10000000) + 621355968000000000
    csoversea_block = bytes.fromhex('ca0163736f7665727365612e7374726f6e67686f6c642e66726565666972656d6f62696c652e636f6d3b302e302e302e303b33342e3132362e37362e34353b33342e38372e3137372e31343b33342e38372e3137302e3233303b33352e3138352e3138332e3537000000000000010000000000000000000000000100000000000100000000030200') + _sync_has_ssan_zig(int(client_launch_ticks)) + b'\x02\x00'
    mid = bytes.fromhex('0000000001010101030101') + _sync_has_ssan_zig(len(reg)) + reg.encode()
    mid += bytes.fromhex('0001030001000004')
    mid += _sync_has_ssan_zig(len(client_version)) + client_version.encode()
    mid += _sync_has_ssan_zig(len(client_version_code)) + client_version_code.encode()
    mid += csoversea_block
    clean_ip = server_ip.split(':')[0] if server_ip else '0.0.0.0'
    mid += _sync_has_ssan_zig(len(clean_ip)) + clean_ip.encode()
    if access_token:
        clean_acc = access_token.strip()
        mid += _sync_has_ssan_zig(len(clean_acc)) + clean_acc.encode()
    mid += _sync_has_ssan_zig(len(esh)) + esh
    tg = _sync_uleb_encode(int(account_id)) + _sync_uleb_encode(int(block_val)) + _sync_uleb_encode(1) + _sync_uleb_encode(int(mode_id)) + _sync_uleb_encode(int(block_val)) + _sync_uleb_encode(int(map_id)) + mid
    process = _sync_sv_frame(94, match_code, 2, 447, 0, 1, garena420, udp_key)
    loading = _sync_sv_frame(90, match_code, 2, 448, 1, 1, tg, udp_key)
    return (process.hex(), loading.hex())

async def build_movement_packet_2001(key_bytes, msg_key, player_state, x, y, z, tick, counter, move_state, account_uid, room_code, phase='arena'):
    if phase == 'game':
        TAIL = b'\x00' * 7 + b'\x93\xca\xd5\xf9\x0b' + b'\x8e\xfe\xfc\xf7\x0b' + b'\xf4\xe0\xfe\xf7\x03' + b'\x00\x00'
    else:
        TAIL = b'\x00' * 7 + b'\xbd\xb6\xe1\xf3\x03' + b'\x00' + b'\xc4\xb6\xe1\xfb\x0b' + b'\x00\x00'
    body = bytearray()
    body += await uleb_encode(int(account_uid))
    body += await uleb_encode(int(player_state))
    body += await zigzag_encode_signed(int(x))
    body += await zigzag_encode_signed(int(y))
    body += await zigzag_encode_signed(int(z))
    body += b'\x00'
    body += await uleb_encode(int(move_state))
    body += TAIL
    body += await uleb_encode(int(tick))
    body += b'\x00\x00\x00'
    body += await uleb_encode(int(counter))
    body = bytes(body)
    k = key_bytes[0]
    v80 = (k << 8 | k) & 65535
    h = bytearray()
    h.append(msg_key & 255)
    h.append(0)
    h.append(0 ^ k)
    h += ((2001 ^ v80) & 65535).to_bytes(2, 'little')
    h += ((len(body) ^ v80) & 65535).to_bytes(2, 'little')
    h.append(0 ^ k)
    h[1] = await crc7_buff(0, bytes(h[2:]) + body) & 127
    return bytes(h) + body

class MovementTracker:
    PLAYER_STATE = {'idle': 0, 'walk': 1, 'run': 2, 'sprint': 3, 'jump': 4, 'crouch': 5, 'prone': 6}

    def __init__(self, pattern='circle', radius=180):
        self.pattern = pattern
        self.radius = int(radius)
        self.tick = 0
        self.counter = 0
        self.angle = random.uniform(0, 6.2832)
        self.speed_multiplier = 1.0
        self.dir_flip = 1
        self._next_speed_roll = time.time()
        self.state = 'walk'
        self.state_start = time.time()
        self.state_duration = random.uniform(2.0, 4.0)
        self._roll_new_speed()

    def _roll_new_speed(self):
        try:
            lo, hi = (float(MOVEMENT_SPEED_MIN), float(MOVEMENT_SPEED_MAX))
            if hi < lo:
                lo, hi = (hi, lo)
            self.speed_multiplier = round(random.uniform(lo, hi), 2)
        except Exception:
            self.speed_multiplier = 1.0
        self._next_speed_roll = time.time() + MOVEMENT_UPDATE_SPEED_EVERY

    def _pick_next_state(self):
        r = random.random()
        ci = MOVEMENT_STATE_IDLE_CHANCE
        cw = ci + MOVEMENT_STATE_WALK_CHANCE
        cr = cw + MOVEMENT_STATE_RUN_CHANCE
        cs = cr + MOVEMENT_STATE_SPRINT_CHANCE
        cj = cs + MOVEMENT_STATE_JUMP_CHANCE
        cc = cj + MOVEMENT_STATE_CROUCH_CHANCE
        if r < ci:
            return ('idle', random.uniform(0.6, 1.6))
        elif r < cw:
            return ('walk', random.uniform(1.6, 3.0))
        elif r < cr:
            return ('run', random.uniform(2.0, 4.0))
        elif r < cs:
            return ('sprint', random.uniform(1.2, 2.5))
        elif r < cj:
            return ('jump', random.uniform(0.35, 0.65))
        elif r < cc:
            return ('crouch', random.uniform(1.2, 2.5))
        else:
            return ('prone', random.uniform(1.5, 3.5))

    def _generate_movement(self):
        p = (self.pattern or 'circle').lower()
        x = y = z = 0
        ms = 0
        if p == 'circle':
            self.angle += 0.35 * self.dir_flip
            if self.angle > 6.2832:
                self.angle -= 6.2832
            elif self.angle < 0:
                self.angle += 6.2832
            x = int(self.radius * random.uniform(0.9, 1.1) * (1.0 if self.angle % 3.14 < 1.57 else -1.0))
            y = int(self.radius * random.uniform(0.4, 0.6))
            z = int(self.radius * random.uniform(0.9, 1.1) * (1.0 if self.angle % 6.28 < 3.14 else -1.0))
            ms = 15
        else:
            x = random.randint(-self.radius, self.radius)
            y = random.randint(-40, 40)
            z = random.randint(-self.radius, self.radius)
            ms = random.choice([1, 2, 4, 8, 15])
        return (x, y, z, ms)

    def next(self):
        now = time.time()
        if now >= self._next_speed_roll:
            self._roll_new_speed()
        if now - self.state_start > self.state_duration:
            old = self.state
            self.state, self.state_duration = self._pick_next_state()
            self.state_start = now
            if old != self.state:
                print_info(f'[MOVE] {old} -> {self.state} ({self.state_duration:.2f}s)')
        self.tick = self.tick + 1 & 4294967295
        self.counter = self.counter + 1 & 4294967295
        ps = self.PLAYER_STATE.get(self.state, 1)
        if self.state in ('idle', 'crouch', 'prone'):
            x = y = z = 0
            move_state = 0
        else:
            x, y, z, move_state = self._generate_movement()
        return (ps, x, y, z, move_state, self.tick, self.counter, self.speed_multiplier, self.state)

async def movement_worker(sock, ip, port, udp_key_bytes, match_code, account_id, stop_event, match_index):
    loop = asyncio.get_event_loop()
    addr = (ip, port)
    tracker = MovementTracker(pattern=MOVEMENT_PATTERN, radius=MOVEMENT_RADIUS)
    sent = 0
    try:
        await asyncio.sleep(bypass_jitter(3.0, 0.5))
        while not stop_event.is_set():
            try:
                ps, x, y, z, ms, tick, cnt, sm, st = tracker.next()
                pkt = await build_movement_packet_2001(udp_key_bytes, 107, ps, x, y, z, tick, cnt, ms, account_id, match_code, phase='arena')
                await loop.sock_sendto(sock, pkt, addr)
                sent += 1
                if sent % 30 == 0:
                    print_info(f'[MOVE] #{match_index} sent={sent} {st}({ps}) rate={sm}x')
                base = MOVEMENT_TICK_MS / 1000.0
                try:
                    smx = max(0.7, min(float(sm), 1.6))
                except Exception:
                    smx = 1.0
                wait = max(0.1, min(base / smx, 0.4))
                wait = bypass_packet_jitter(wait, 0.2)
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=wait)
                    break
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(0.5)
    except asyncio.CancelledError:
        pass
    finally:
        print_info(f'[MOVE] #{match_index} stopped sent={sent}')

async def send_anti_afk_fire(sock, addr, udp_key_bytes, match_code, account_id):
    try:
        _, nr = _sync_layouts_from_mask(match_code)
        try:
            pid = int(account_id)
        except Exception:
            pid = 0
        ts = int(time.time() * 1000) & 4294967295
        wid = random.choice([101, 102, 103, 201, 202])
        fire = struct.pack('<IIHB', pid & 4294967295, ts, wid, 1)
        fp = _sync_build_packet(104, nr, 0, 104, None, 0, fire, udp_key_bytes, encrypted=False)
        loop = asyncio.get_running_loop()
        res = _udp_send(loop, sock, fp, addr)
        if res is not None:
            await res
        await asyncio.sleep(bypass_jitter(random.uniform(0.15, 0.3), 0.05))
        stop = struct.pack('<IIHB', pid & 4294967295, ts + 200, wid, 0)
        sp = _sync_build_packet(104, nr, 0, 105, None, 0, stop, udp_key_bytes, encrypted=False)
        res2 = _udp_send(loop, sock, sp, addr)
        if res2 is not None:
            await res2
        return True
    except Exception:
        return False

async def anti_afk_worker(sock, ip, port, udp_key_bytes, match_code, account_id, stop_event, match_index):
    addr = (ip, port)
    fires = 0
    try:
        await asyncio.sleep(bypass_jitter(6.0, 0.8))
        while not stop_event.is_set():
            try:
                if await send_anti_afk_fire(sock, addr, udp_key_bytes, match_code, account_id):
                    fires += 1
                w = random.uniform(ANTI_AFK_MIN_INTERVAL, ANTI_AFK_MAX_INTERVAL)
                w = bypass_packet_jitter(w, 0.25)
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=w)
                    break
                except asyncio.TimeoutError:
                    pass
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(1.0)
    except asyncio.CancelledError:
        pass
    finally:
        if DEBUG_TEAM_PACKETS and fires > 0:
            print_info(f'[AFK] #{match_index} Fires={fires}')

def read_varint(data: bytes, offset: int) -> Tuple[int, int]:
    r, s = (0, 0)
    while True:
        if offset >= len(data):
            raise IndexError('offset out of bounds')
        b = data[offset]
        offset += 1
        r |= (b & 127) << s
        if not b & 128:
            break
        s += 7
    return (r, offset)
MSG_PLAYER_STATE_SYNC = next((mid for mid, name in MESSAGE_ID_TO_NAME.items() if name == 'UDP_PLAYER_STATE_SYNC'), 2001)
_ZIGZAG_SMALL = tuple((_sync_uleb_encode((i << 1 ^ i >> 63) & 18446744073709551615) for i in range(-2048, 2048)))

def _sync_zigzag_encode(n):
    if -2048 <= n < 2048:
        return _ZIGZAG_SMALL[n + 2048]
    z = (n << 1 ^ n >> 63) & 18446744073709551615
    return _sync_uleb_encode(z)

async def zigzag_encode(n):
    return _sync_zigzag_encode(n)

def zigzag_decode(n):
    return n >> 1 ^ -(n & 1)

def read_varints(buf):
    out = []
    off = 0
    while off < len(buf):
        v, off = read_varint(buf, off)
        out.append(v)
    return out

def float_to_u32(f):
    return struct.unpack('<I', struct.pack('<f', float(f) + 0.0))[0]
AUTO_MOVE_SPAWN_TIMEOUT = 15.0
AUTO_MOVE_TICK_INTERVAL = 0.16
AUTO_MOVE_DEFAULT_RTT = 45
AUTO_MOVE_MSG_KEYS = [100, 101, 102, 103, 104, 105, 106, 107, 108, 109]
AUTO_MOVE_RUN_SPEED = 450.0
AUTO_MOVE_TURN_PER_TICK = 18.0
AUTO_MOVE_RADIUS = 2500.0
ENABLE_LEGACY_ANTI_AFK_FIRE = False

class MoveState:

    def __init__(self):
        self.session_start = time.time()
        self.slot = None
        self.server_pos = None
        self.server_physx_state = None
        self.server_vel_y = 0
        self.server_update_seq = 0
        self.pending_ack = None
        self.rtt_ms = None
        self.ping_sent = {}
        self.cmd_counts = collections.Counter()
        self.undecoded = 0
        self.last_2001_head = None
        self.owner_uid = None

    def diagnostics(self):
        top = ', '.join((f'{c}x{n}' for c, n in self.cmd_counts.most_common(10))) or 'none'
        return f'cmds[{top}] | undecoded {self.undecoded} | 2001 seq {self.server_update_seq} | slot {self.slot}'

    def on_server_frame(self, frame):
        self.cmd_counts[frame['cmd']] += 1
        if frame.get('kind') == 'RUDP' and frame.get('orderId') is not None:
            oid = frame['orderId']
            if self.pending_ack is None or oid - self.pending_ack & 65535 < 32768:
                self.pending_ack = oid
        if frame['cmd'] == MSG_PLAYER_STATE_SYNC:
            self._on_own_state(frame['content'] or b'')
        elif frame['cmd'] == 3:
            c = frame['content'] or b''
            if len(c) >= 4:
                sent = self.ping_sent.pop(struct.unpack_from('<I', c, 0)[0], None)
                if sent is not None:
                    self.rtt_ms = int((time.time() - sent) * 1000)

    def _on_own_state(self, content):
        if not content or len(content) < 16 or content[0] != 0 or (content[1] != 2):
            return
        try:
            v = read_varints(content)
        except Exception:
            self.last_2001_head = f'unparseable {content[:12].hex()}'
            return
        self.last_2001_head = v[:4]
        if len(v) < 16 or v[0] != 0 or v[1] != 2:
            return
        self.slot = v[2]
        self.server_pos = (zigzag_decode(v[3]), zigzag_decode(v[4]), zigzag_decode(v[5]))
        self.server_vel_y = zigzag_decode(v[12])
        self.server_physx_state = v[14]
        self.server_update_seq += 1
_LIVE_UDP_GAMES = 0
_UDP_NEEDED_CMDS = frozenset((1, 2, 3, 100, 101, 103, 107, MSG_PLAYER_STATE_SYNC))

def _adaptive_move_interval() -> float:
    n = _LIVE_UDP_GAMES
    if _IS_LOW_CORE_ENV:
        if n <= 14:
            return AUTO_MOVE_TICK_INTERVAL
        return min(0.36, AUTO_MOVE_TICK_INTERVAL + (n - 14) * 0.005)
    if n <= 24:
        return AUTO_MOVE_TICK_INTERVAL
    return min(0.32, AUTO_MOVE_TICK_INTERVAL + (n - 24) * 0.004)

def _sync_build_player_state_sync_2001(key_bytes, mask, msg_key, slot, pos, stick, move_input, vel, physx_state, physx_pose, facing, net_tick, counter_ms, ack_order=None):
    body = bytearray()
    body += _sync_uleb_encode(5 << 24 | int(slot))
    for value in (*pos, *stick, *move_input, *vel):
        body += _sync_zigzag_encode(int(round(value)))
    body += _sync_uleb_encode(int(physx_state))
    body += _sync_uleb_encode(int(physx_pose))
    body += struct.pack('<I', float_to_u32(facing[0]))
    body += struct.pack('<I', float_to_u32(facing[2]))
    body += _sync_uleb_encode(int(net_tick))
    body += b'\x00\x00\x00'
    body += _sync_uleb_encode(int(counter_ms))
    k = key_bytes[0]
    v80 = (k << 8 | k) & 65535
    flags = 4 if ack_order is not None else 0
    nr = _sync_layouts_from_mask(mask)[1]
    hdr = bytearray([msg_key & 255, 0])
    hdr += _sync_encode_header(nr, 0, MSG_PLAYER_STATE_SYNC, None, flags, len(body), k, v80)
    if ack_order is not None:
        a = (int(ack_order) & 65535 ^ v80) & 65535
        hdr += bytes([a & 255, a >> 8, k])
    packet = bytearray(hdr) + body
    packet[1] = _sync_crc7_buff(0, memoryview(packet)[2:]) & 127
    return bytes(packet)

async def build_player_state_sync_2001(key_bytes, mask, msg_key, slot, pos, stick, move_input, vel, physx_state, physx_pose, facing, net_tick, counter_ms, ack_order=None):
    return _sync_build_player_state_sync_2001(key_bytes, mask, msg_key, slot, pos, stick, move_input, vel, physx_state, physx_pose, facing, net_tick, counter_ms, ack_order=ack_order)

async def phase_tick_2000_worker(sock, ip, port, key_bytes, mask, state, stop_event):
    loop = asyncio.get_running_loop()
    nr = _sync_layouts_from_mask(mask)[1]
    tick_val = 60
    prev_physx = None
    try:
        while not stop_event.is_set():
            if state.slot is not None:
                cur_px = state.server_physx_state
                if prev_physx is not None and prev_physx != cur_px and (cur_px in (3, 4)):
                    tick_val = 60
                prev_physx = cur_px
                tick_val += 60
                body = _sync_uleb_encode(tick_val)
                ack_ord = None
                if state.pending_ack is not None:
                    ack_ord, state.pending_ack = (state.pending_ack, None)
                flags = 4 if ack_ord is not None else 0
                k = key_bytes[0]
                v80 = (k << 8 | k) & 65535
                hdr = bytearray([random.choice(AUTO_MOVE_MSG_KEYS) & 255, 0])
                hdr += _sync_encode_header(nr, 0, 2000, None, flags, len(body), k, v80)
                if ack_ord is not None:
                    a = (int(ack_ord) & 65535 ^ v80) & 65535
                    hdr += bytes([a & 255, a >> 8, k])
                pkt = bytearray(hdr) + body
                pkt[1] = _sync_crc7_buff(0, memoryview(pkt)[2:]) & 127
                try:
                    res = _udp_send(loop, sock, bytes(pkt), (ip, port))
                    if res is not None:
                        await res
                except Exception:
                    pass
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=bypass_packet_jitter(1.85, 0.15))
                return
            except asyncio.TimeoutError:
                pass
    except asyncio.CancelledError:
        pass

async def auto_move_loop(sock, ip, port, key_bytes, mask, state, stop_event, label=''):
    loop = asyncio.get_running_loop()

    async def wait(seconds):
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return False
    next_report = time.time() + AUTO_MOVE_SPAWN_TIMEOUT
    while state.slot is None or state.server_pos is None:
        if time.time() > next_report and DEBUG_TEAM_PACKETS:
            print_warning(f'[MOVE]{label} waiting own-state: {state.diagnostics()}')
            next_report = time.time() + AUTO_MOVE_SPAWN_TIMEOUT
        if await wait(0.15):
            return
    pos = list(state.server_pos)
    seen_seq = state.server_update_seq
    heading = random.uniform(-math.pi, math.pi)
    anchor = list(pos)
    target = None
    target_set_at = 0.0
    last_send = time.time()
    while not stop_event.is_set():
        now = time.time()
        dt_ms = max(10.0, (now - last_send) * 1000.0)
        last_send = now
        if state.server_update_seq != seen_seq and state.server_pos:
            seen_seq = state.server_update_seq
            sx, sy, sz = state.server_pos
            if (state.server_physx_state or 0) != 0 or math.hypot(sx - pos[0], sz - pos[2]) > 800.0 or abs(sy - pos[1]) > 300.0:
                pos = [sx, sy, sz]
                if (state.server_physx_state or 0) == 0:
                    anchor = list(pos)
        px_state = int(state.server_physx_state or 0)
        ux, uz = (math.sin(heading), math.cos(heading))
        stick = (round(ux * 100), 0.0, round(uz * 100))
        if px_state != 0:
            move_input = (-71, 71) if px_state in (2, 4) else (0, 0)
            vel = (0, int(state.server_vel_y or 0), 0)
            pose = 5 if px_state == 4 else 0
            heading += random.uniform(-0.08, 0.08)
        else:
            if target is None or now - target_set_at > 8.0:
                ang = random.uniform(-math.pi, math.pi)
                dist = random.uniform(400.0, AUTO_MOVE_RADIUS)
                target = (anchor[0] + math.sin(ang) * dist, pos[1], anchor[2] + math.cos(ang) * dist)
                target_set_at = now
            dx = target[0] - pos[0]
            dz = target[2] - pos[2]
            if math.hypot(dx, dz) < 120.0:
                target = None
                move_input = (0, 0)
                vel = (0, 0, 0)
                pose = 0
            else:
                want = math.atan2(dx, dz)
                diff = (want - heading + math.pi) % (2 * math.pi) - math.pi
                max_turn = math.radians(AUTO_MOVE_TURN_PER_TICK)
                heading += max(-max_turn, min(max_turn, diff))
                ux, uz = (math.sin(heading), math.cos(heading))
                stick = (ux * 100, 0.0, uz * 100)
                move_input = (stick[0], stick[2])
                speed = AUTO_MOVE_RUN_SPEED * random.uniform(0.85, 1.05)
                step = speed * dt_ms / 100.0
                vel = (ux * speed, 0, uz * speed)
                pose = 2
                pos[0] += ux * step
                pos[2] += uz * step
        facing = (math.sin(heading), 0.0, math.cos(heading))
        rtt = state.rtt_ms if state.rtt_ms is not None else AUTO_MOVE_DEFAULT_RTT
        ack = None
        if state.pending_ack is not None:
            ack, state.pending_ack = (state.pending_ack, None)
        try:
            pkt = _sync_build_player_state_sync_2001(key_bytes, mask, random.choice(AUTO_MOVE_MSG_KEYS), state.slot, pos, stick, move_input, vel, px_state, pose, facing, max(10, min(1000, rtt)), int((now - state.session_start) * 1000), ack_order=ack)
            res = _udp_send(loop, sock, pkt, (ip, port))
            if res is not None:
                await res
        except Exception as e:
            if DEBUG_TEAM_PACKETS:
                print_warning(f'[MOVE]{label} send err: {e}')
        if await wait(bypass_packet_jitter(_adaptive_move_interval(), 0.2)):
            return

class _MatchUDPProtocol(asyncio.DatagramProtocol):

    def __init__(self, on_pkt, on_err):
        self.on_pkt = on_pkt
        self.on_err = on_err
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        self.on_pkt(data, addr)

    def error_received(self, exc):
        self.on_err(exc)

async def play_game(server_ip_port, thunder, sharma, udp_key, match_code, account_id, player_region, client_version, key, iv, match_index, on_match_complete=None, bot_uid=None, match_key=None):
    global _LIVE_UDP_GAMES
    _LIVE_UDP_GAMES += 1
    t0 = time.time()
    ping_task = anti_task = move_task = tick_task = None
    transport = None
    ping_stop = asyncio.Event()
    anti_stop = asyncio.Event()
    move_stop = asyncio.Event()
    wake_event = asyncio.Event()
    uid_str = str(account_id)
    stat_uid = str(bot_uid or account_id)
    move_state = MoveState()
    move_state.owner_uid = uid_str
    completed = False
    try:
        ip, port = server_ip_port.split(':')
        port = int(port)
        rip = await resolve_host_cloudflare(ip)
        loop = asyncio.get_running_loop()
        udp_key_bytes = bytes.fromhex(udp_key)
        _, nr_mask = _sync_layouts_from_mask(match_code)
        ack_state = 'waiting_for_hello_reply'
        thunder_sent = False
        join_match_rcv = False
        local_closed = False
        send_lock = asyncio.Lock()
        anti_started = False
        last_activity = time.time()
        consecutive_resets = 0
        thunder_bytes = bytes.fromhex(thunder)
        sharma_bytes = bytes.fromhex(sharma)

        def _on_datagram(resp, saddr):
            nonlocal last_activity, consecutive_resets, ack_state, join_match_rcv, completed, local_closed
            if local_closed or not resp:
                return
            last_activity = time.time()
            consecutive_resets = 0
            frame = _sync_decode_packet(resp, udp_key_bytes, match_code, needed_cmds=_UDP_NEEDED_CMDS)
            if not frame:
                return
            try:
                move_state.on_server_frame(frame)
            except Exception:
                pass
            cmd = frame['cmd']
            if cmd in (103, 107):
                print_success(f'[MATCH #{match_index}] END cmd={cmd}')
                completed = True
                local_closed = True
                anti_stop.set()
                move_stop.set()
                ping_stop.set()
                if transport is not None:
                    try:
                        transport.close()
                    except Exception:
                        pass
                wake_event.set()
                return
            if cmd == 101:
                try:
                    a = _sync_build_packet(104, nr_mask, 0, 2, None, 1, b'\x01\x00', udp_key_bytes)
                    if transport is not None:
                        transport.sendto(a, saddr)
                except Exception:
                    pass
                return
            pt = _sync_classify(frame)
            if pt in ('ACK', 'PING', 'HELLO', 'JOIN_MATCH'):
                if pt == 'HELLO' and ack_state == 'waiting_for_hello_reply':
                    _, r = _sync_reply_for(frame, udp_key_bytes, match_code, ack_style='short')
                    if r and transport is not None:
                        transport.sendto(r, saddr)
                    ack_state = 'ack_sent_waiting'
                elif pt == 'ACK':
                    if ack_state == 'waiting_for_hello_reply':
                        _, r = _sync_reply_for(frame, udp_key_bytes, match_code)
                        if r and transport is not None:
                            transport.sendto(r, saddr)
                        ack_state = 'ready_to_send_thunder'
                        wake_event.set()
                    elif ack_state == 'ack_sent_waiting':
                        ack_state = 'ready_to_send_thunder'
                        wake_event.set()
                    else:
                        _, r = _sync_reply_for(frame, udp_key_bytes, match_code)
                        if r and transport is not None:
                            transport.sendto(r, saddr)
                elif pt == 'PING':
                    _, r = _sync_reply_for(frame, udp_key_bytes, match_code)
                    if r and transport is not None:
                        transport.sendto(r, saddr)
                elif pt == 'JOIN_MATCH' and (not join_match_rcv):
                    _, r = _sync_reply_for(frame, udp_key_bytes, match_code)
                    if r and transport is not None:
                        transport.sendto(r, saddr)
                        join_match_rcv = True

        def _on_udp_err(exc):
            nonlocal consecutive_resets
            is_reset = isinstance(exc, ConnectionResetError) or getattr(exc, 'winerror', 0) in (10054, 10053, 10052) or getattr(exc, 'errno', 0) in (111, 104)
            if is_reset:
                consecutive_resets += 1
                if ack_state == 'thunder_sharma_sent' and consecutive_resets >= 3 and (time.time() - t0 >= 20.0):
                    wake_event.set()
                elif consecutive_resets >= 6 and time.time() - t0 >= 20.0:
                    wake_event.set()
        transport, _ = await loop.create_datagram_endpoint(lambda: _MatchUDPProtocol(_on_datagram, _on_udp_err), local_addr=('0.0.0.0', 0))
        raw_udp_sock = transport.get_extra_info('socket')
        if raw_udp_sock:
            optimize_udp_socket(raw_udp_sock)
        await asyncio.sleep(bypass_hello_delay())
        hello_tag = f'{account_id}_{random.randint(1000, 9999)}'
        hello = _sync_build_hello_packet(hello_tag, udp_key_bytes, match_code)
        transport.sendto(bytes.fromhex(hello), (rip, port))
        ping_task = asyncio.create_task(keepalive_ping(transport, rip, port, udp_key_bytes, match_code, ping_stop))
        last_activity = time.time()
        print_info(f'[MATCH #{match_index}] UDP Handshake -> {server_ip_port}')

        async def start_workers():
            nonlocal anti_task, move_task, tick_task, anti_started
            if anti_started:
                return
            anti_started = True
            tick_task = asyncio.create_task(phase_tick_2000_worker(transport, rip, port, udp_key_bytes, match_code, move_state, move_stop))
            move_task = asyncio.create_task(auto_move_loop(transport, rip, port, udp_key_bytes, match_code, move_state, move_stop, label=f' #{match_index}'))
            if ENABLE_LEGACY_ANTI_AFK_FIRE:
                anti_task = asyncio.create_task(anti_afk_worker(transport, rip, port, udp_key_bytes, match_code, account_id, anti_stop, match_index))
                if DEBUG_TEAM_PACKETS:
                    print_success(f'[AFK] Worker #{match_index}')

        async def send_startup():
            nonlocal ack_state, thunder_sent
            if thunder_sent:
                return
            async with send_lock:
                if thunder_sent:
                    return
                try:
                    transport.sendto(thunder_bytes, (rip, port))
                    thunder_sent = True
                    await asyncio.sleep(bypass_jitter(0.02, 0.01))
                    ack = _sync_build_packet(104, nr_mask, 0, 2, None, 1, b'\x01\x00', udp_key_bytes)
                    transport.sendto(ack, (rip, port))
                    await asyncio.sleep(bypass_jitter(0.04, 0.01))
                    transport.sendto(sharma_bytes, (rip, port))
                    ack_state = 'thunder_sharma_sent'
                    print_success(f'[MATCH #{match_index}] Startup delivered')
                    await start_workers()
                except Exception as e:
                    print_error(f'[MATCH #{match_index}] startup: {e}')
        while not local_closed:
            now = time.time()
            if now - t0 > MAX_MATCH_DURATION:
                break
            if bot_state.is_paused(stat_uid):
                break
            if ack_state == 'ready_to_send_thunder' and (not thunder_sent):
                await start_startup_safe(send_startup)
            elif ack_state == 'waiting_for_hello_reply':
                if now - last_activity > 5.0:
                    try:
                        hp = _sync_build_hello_packet(hello_tag, udp_key_bytes, match_code)
                        transport.sendto(bytes.fromhex(hp), (rip, port))
                    except Exception:
                        pass
                    last_activity = now
                if now - t0 > 25.0:
                    print_warning(f'[MATCH #{match_index}] Handshake timeout')
                    break
            elif ack_state == 'thunder_sharma_sent':
                if consecutive_resets >= 3 and now - t0 >= 20.0 or now - last_activity > MATCH_IDLE_TIMEOUT:
                    reason = f'UDP closed {int(now - t0)}s' if consecutive_resets >= 3 else 'UDP idle'
                    print_success(f'[MATCH #{match_index}] Finished naturally ({reason})')
                    completed = True
                    break
            elif consecutive_resets >= 6 and now - t0 >= 20.0:
                break
            wake_event.clear()
            if local_closed:
                break
            if ack_state == 'ready_to_send_thunder' and (not thunder_sent):
                continue
            try:
                await asyncio.wait_for(wake_event.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass
        if completed:
            try:
                await add_glory(1)
            except Exception:
                pass
        return f'match #{match_index} finished'
    except Exception as e:
        print_error(f'[MATCH #{match_index}] {e}')
        return f'match #{match_index} error'
    finally:
        _LIVE_UDP_GAMES = max(0, _LIVE_UDP_GAMES - 1)
        if completed:
            try:
                bot_state.increment_match(stat_uid, match_key=match_key)
            except Exception:
                pass
            if on_match_complete:
                try:
                    asyncio.create_task(on_match_complete())
                except Exception:
                    pass
        if transport is not None:
            try:
                transport.close()
            except Exception:
                pass
        anti_stop.set()
        move_stop.set()
        ping_stop.set()
        _to_cancel = [t for t in (anti_task, move_task, tick_task, ping_task) if t and (not t.done())]
        for t in _to_cancel:
            t.cancel()
        if _to_cancel:
            try:
                await asyncio.gather(*_to_cancel, return_exceptions=True)
            except Exception:
                pass
        rem = await _dec_match(stat_uid)
        _cap_txt = f'{rem}/{MAX_CONCURRENT_MATCHES}' if MAX_CONCURRENT_MATCHES > 0 else f'{rem} live'
        if completed:
            print_success(f'[MATCH #{match_index}] Complete | UID: {stat_uid} | Active: {_cap_txt} · Next slot ready')
        else:
            total = await _get_total_match_count()
            print_success(f'[MATCH #{match_index}] Match Closed | Active: {_cap_txt} | Total Live: {total}')
        try:
            bot_state.update_status(stat_uid, 'IN_MATCH' if rem > 0 else 'ONLINE', rem)
        except Exception:
            pass

async def start_startup_safe(fn):
    try:
        await fn()
    except Exception:
        pass

def _get_region_from_jwt(jwt_token):
    try:
        p = jwt_token.split('.')[1]
        p += '=' * (-len(p) % 4)
        d = json.loads(base64.urlsafe_b64decode(p))
        return (d.get('lock_region') or d.get('noti_region') or 'ID').upper()
    except Exception:
        return 'ID'

def _get_region_url(region):
    r = str(region or '').upper()
    if r == 'IND':
        return 'https://clientbp.freefireind.in'
    if r in ('BR', 'US', 'NA'):
        return 'https://client.us.freefiremobile.com'
    return 'https://clientbp.ppmainecoonghj.com'

def _normalize_server_url(url, region=''):
    r = str(region or '').upper()
    u = str(url or '').strip().rstrip('/')
    if r == 'IND':
        if not u or 'client.ind.freefiremobile.com' in u or 'ppmainecoonghj.com' in u:
            return 'https://clientbp.freefireind.in'
    return u or _get_region_url(r)

def _create_clan_payload(clan_id):
    try:
        raw = encode_varint(8) + encode_varint(int(clan_id))
        return AES.new(AES_KEY, AES.MODE_CBC, AES_IV).encrypt(pad(raw, AES.block_size))
    except Exception:
        return None

async def join_clan(jwt_token, clan_id, region_hint=None, server_url=None):
    try:
        region = (str(region_hint or '').strip() or _get_region_from_jwt(jwt_token)).upper()
        base_url = _normalize_server_url(server_url or _get_region_url(region), region)
        payload = _create_clan_payload(clan_id)
        if not payload:
            return (False, 'payload build failed')
        hdrs = {'Expect': '100-continue', 'Authorization': f'Bearer {jwt_token}', 'X-Unity-Version': '2018.4.12f1', 'X-GA': 'v1 1', 'ReleaseVersion': 'OB55', 'Content-Type': 'application/octet-stream', 'User-Agent': 'UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)', 'Host': base_url.replace('https://', '').split('/')[0], 'Connection': 'Keep-Alive', 'Accept-Encoding': 'gzip'}
        r = await client.post(base_url.rstrip('/') + '/RequestJoinClan', headers=hdrs, content=payload, timeout=15.0)
        print_info(f'[CLAN] Join status: {r.status_code} | Region: {region} | Host: {base_url}')
        if r.status_code == 200:
            print_success(f'[CLAN] Join request sent for clan {clan_id}')
            return (True, '')
        return (False, r.text.strip()[:120])
    except Exception as e:
        print_error(f'[CLAN] Join error: {e}')
        return (False, str(e))

async def _process_social_packet(raw_bytes, account_data, tag='MAIN'):
    try:
        hex_data = raw_bytes.hex()
        candidates = []
        if len(raw_bytes) >= 6:
            plen = raw_bytes[4]
            if 0 < plen <= len(raw_bytes) - 5:
                try:
                    inner = bytes(raw_bytes[5:5 + plen])
                    d0 = decode_protobuf_dict_safe(inner) or _wrap_manual(inner)
                    if d0:
                        candidates.append((5, d0))
                except Exception:
                    pass
        for off in [5, 6, 10, 8, 12, 4, 0]:
            if off >= len(hex_data):
                continue
            try:
                inner = bytes.fromhex(hex_data[off:])
            except Exception:
                continue
            decoded = decode_protobuf_dict_safe(inner) or _wrap_manual(inner)
            if decoded:
                candidates.append((off, decoded))
        if not candidates:
            return
        candidates.sort(key=lambda x: len(x[1]) if isinstance(x[1], dict) else 0, reverse=True)
        best_off, decoded = candidates[0]

        def _v(c, k):
            if not isinstance(c, dict):
                return None
            v = c.get(k) if k in c else c.get(str(k))
            if isinstance(v, dict) and 'data' in v:
                return v['data']
            return v
        f5w = decoded.get('5') or decoded.get(5) if isinstance(decoded, dict) else None
        f5 = f5w['data'] if isinstance(f5w, dict) and 'data' in f5w else f5w
        target = None
        if isinstance(f5, dict):
            for fk in [1, 2, 3, 4, 6]:
                c = _v(f5, fk)
                if c and str(c).isdigit() and (6 <= len(str(c)) <= 15):
                    target = str(c)
                    break
        if not target:
            return
        own = str(account_data.get('account_id', '')) if account_data else ''
        if own and target == own:
            return
        if not _accept_friend_request or not account_data:
            return
        jwt = account_data.get('token')
        srv = account_data.get('server_url')
        rel = account_data.get('release_version')
        own_id = account_data.get('account_id')
        if not (jwt and srv and rel and own_id):
            return
        url = f"{srv.rstrip('/')}/ConfirmFriendRequest"
        fields = {'1': int(target), '2': int(own_id)}
        try:
            payload = bytes.fromhex(encrypt_api(create_proto(fields).hex()))
            hdrs = {'authorization': f'Bearer {jwt}', 'host': srv.replace('https://', '').replace('http://', '').split('/')[0], 'x-ga': 'v1 1', 'content-type': 'application/x-www-form-urlencoded', 'accept-encoding': 'deflate, gzip', 'releaseversion': f'{rel}', 'user-agent': 'UnityPlayer/2022.3.47f1', 'accept': '*/*', 'x-unity-version': '2022.3.47f1'}
            r = await client.post(url, headers=hdrs, content=payload, timeout=8.0)
            if r.status_code == 200 and len(r.content) > 0:
                print_success(f'[FRIEND-{tag}]  {target}')
        except Exception:
            pass
    except Exception:
        pass

def _wrap_manual(inner):
    try:
        alt = _decode_proto_manual(inner)
        if alt and len(alt) > 0:
            return {str(k): {'data': v} for k, v in alt.items()}
    except Exception:
        pass
    return None

def _raw_fields_multi(data: bytes) -> dict:
    out = {}
    offset = 0
    data_len = len(data)
    while offset < data_len:
        header = 0
        shift = 0
        while offset < data_len:
            b = data[offset]
            offset += 1
            header |= (b & 127) << shift
            if not b & 128:
                break
            shift += 7
            if shift > 28:
                break
        if header == 0:
            break
        fn = header >> 3
        wt = header & 7
        if wt == 0:
            v = 0
            shift = 0
            while offset < data_len:
                b = data[offset]
                offset += 1
                v |= (b & 127) << shift
                if not b & 128:
                    break
                shift += 7
        elif wt == 2:
            ln = 0
            shift = 0
            while offset < data_len:
                b = data[offset]
                offset += 1
                ln |= (b & 127) << shift
                if not b & 128:
                    break
                shift += 7
            if ln > data_len - offset:
                break
            v = bytes(data[offset:offset + ln])
            offset += ln
        elif wt == 5:
            v = bytes(data[offset:offset + 4])
            offset += 4
        elif wt == 1:
            v = bytes(data[offset:offset + 8])
            offset += 8
        else:
            break
        out.setdefault(fn, []).append(v)
    return out

def _parse_team_roster(inner: bytes):
    team_code = None
    uids = set()
    try:
        top = _raw_fields_multi(inner)
        subcmd = top.get(4, [None])[0]
        team_objs = []
        for f5 in top.get(5, []):
            if not isinstance(f5, (bytes, bytearray)):
                continue
            mf = _raw_fields_multi(bytes(f5))
            team_objs.append(mf)
            for f1 in mf.get(1, []):
                if isinstance(f1, (bytes, bytearray)):
                    sub_f1 = _raw_fields_multi(bytes(f1))
                    if subcmd == 12:
                        for v in sub_f1.get(1, []):
                            if isinstance(v, int) and v > 100000:
                                uids.add(str(v))
                    else:
                        team_objs.append(sub_f1)
        for obj in team_objs:
            for code_b in obj.get(11, []):
                if isinstance(code_b, (bytes, bytearray)):
                    s = bytes(code_b).decode('utf-8', 'ignore').strip()
                    if s.isdigit() and len(s) == 7:
                        team_code = s
            for m in obj.get(6, []):
                if isinstance(m, (bytes, bytearray)):
                    mm = _raw_fields_multi(bytes(m))
                    for v in mm.get(1, []):
                        if isinstance(v, int) and v > 100000:
                            uids.add(str(v))
                            break
    except Exception:
        pass
    return (team_code, uids)

async def _handle_team_invite(hex_data, pl, uid_str, current_account_data, current_key, current_iv, writer, ts=None):
    ts = ts or _team_state
    try:
        if DEBUG_TEAM_PACKETS:
            print_info(f'[TEAM-IN {uid_str}] len={pl} hex={hex_data[:80]}')
        try:
            for _roff in (10, 8, 6):
                if len(hex_data) <= _roff + 8:
                    continue
                try:
                    _tc, _uids = _parse_team_roster(bytes.fromhex(hex_data[_roff:]))
                except Exception:
                    continue
                if _tc:
                    async with ts['lock']:
                        if not ts.get('team_code'):
                            ts['team_code'] = _tc
                for _u in _uids:
                    await _team_member_join(_u, ts=ts, confirmed=True)
                if _tc or _uids:
                    break
        except Exception:
            pass
        candidates = []
        for off in [10, 8, 6, 12, 14, 4, 16, 0, 20, 2]:
            if off >= len(hex_data) or len(hex_data) - off < 4:
                continue
            try:
                inner = bytes.fromhex(hex_data[off:])
            except Exception:
                continue
            alt = _decode_proto_manual(inner)
            if alt and len(alt) >= 2:
                candidates.append((off, 'manual', {str(k): {'data': v} for k, v in alt.items()}))
                break
            dec = decode_protobuf_dict_safe(inner)
            if dec and isinstance(dec, dict) and (len(dec) > 0):
                candidates.append((off, 'parser', dec))
                if len(dec) >= 2:
                    break
        if not candidates:
            return False
        candidates.sort(key=lambda x: len(x[2]) if isinstance(x[2], dict) else 0, reverse=True)
        best_off, decoder, dec = candidates[0]
        if DEBUG_TEAM_PACKETS:
            print_info(f'[TEAM-IN {uid_str}] decoded@{best_off}/{decoder} fields={list(dec.keys())[:20]}')

        def _unwrap(d, keys):
            if not isinstance(d, dict):
                return None
            for k in keys:
                v = d.get(k) if k in d else d.get(str(k))
                if isinstance(v, dict) and 'data' in v:
                    return v['data']
                if isinstance(v, dict):
                    return v
            return None
        target_dict = None
        for kp in [['5'], ['4'], ['6'], ['2'], ['1']]:
            u = _unwrap(dec, kp)
            if isinstance(u, dict) and len(u) >= 3:
                target_dict = u
                if DEBUG_TEAM_PACKETS:
                    print_info(f'[TEAM-IN {uid_str}] nested@{kp[0]}')
                break
        if target_dict is None:
            target_dict = dec

        def _g(d, k):
            if not isinstance(d, dict):
                return None
            v = d.get(k) if k in d else d.get(str(k))
            if isinstance(v, dict) and 'data' in v:
                return v['data']
            if isinstance(v, dict):
                for kk in ['1', '2', '3', '4', '5', '6', '7', '8']:
                    vv = v.get(kk) if kk in v else v.get(int(kk))
                    if isinstance(vv, dict) and 'data' in vv:
                        return vv['data']
            return v
        async with ts['members_lock']:
            confirmed_in_team = uid_str in ts.get('confirmed_members', set())

        def _is_valid_group_id(val):
            if not isinstance(val, str):
                return False
            s = val.strip()
            if not 16 <= len(s) <= 48:
                return False
            if s.startswith(('a_', 'http', 'OB', 'IDC', 'com.')):
                return False
            return True
        group_id = None
        for k in list(target_dict.keys()):
            c = _g(target_dict, k)
            if _is_valid_group_id(c):
                group_id = c
                if DEBUG_TEAM_PACKETS or not confirmed_in_team:
                    print_success(f'[TEAM-IN {uid_str}]  group_id@f{k}: {c[:24]}...')
                break
        if not group_id:
            for k in list(dec.keys()):
                c = _g(dec, k)
                if _is_valid_group_id(c):
                    group_id = c
                    if DEBUG_TEAM_PACKETS or not confirmed_in_team:
                        print_success(f'[TEAM-IN {uid_str}]  group_id@root.f{k}: {c[:24]}...')
                    break
        all_f = list(target_dict.keys()) + list(dec.keys())
        tc = None
        for k in all_f:
            c = _g(target_dict, k) or _g(dec, k)
            if c and str(c).isdigit() and (len(str(c)) == 7):
                tc = str(c)
                break
        if tc:
            async with ts['lock']:
                prev_tc = ts.get('team_code')
                ts['team_code'] = tc
            if prev_tc != tc or DEBUG_TEAM_PACKETS:
                print_success(f'[TEAM-IN {uid_str}]  Team Code: {tc}')
        own_acc = str(current_account_data.get('account_id')) if current_account_data else None
        async with ts['lock']:
            known_peers = set(ts.get('peers', {}).keys()) | set(ts.get('known_uids', set()))
            ldr_uid = ts.get('leader_uid')
        inviter = None
        candidates_uid = []
        for k in all_f:
            c = _g(target_dict, k) or _g(dec, k)
            cs = str(c) if c is not None else ''
            if cs.isdigit() and 8 <= len(cs) <= 15 and (cs != uid_str) and (cs != own_acc) and (cs != tc):
                candidates_uid.append(cs)
        if ldr_uid and ldr_uid in candidates_uid:
            inviter = ldr_uid
        else:
            for cs in candidates_uid:
                if cs in known_peers:
                    inviter = cs
                    break
        if not inviter and ldr_uid and (ldr_uid != uid_str):
            inviter = ldr_uid
        elif not inviter and candidates_uid:
            inviter = candidates_uid[0]
        is_member = ldr_uid != uid_str
        if inviter and group_id and is_member:
            if confirmed_in_team:
                return True
            cur_ep = int(ts.get('epoch', 0))
            last_map = ts.setdefault('last_accept', {})
            prev_ts = last_map.get((uid_str, cur_ep, group_id), 0.0)
            if time.time() - prev_ts < 2.5:
                return True
            last_map[uid_str, cur_ep, group_id] = time.time()
            print_success(f'[TEAM-IN {uid_str}]  ACCEPT: inviter={inviter} group={group_id[:16]}...')
            accepted = False
            _reg = str(current_account_data.get('region', 'BD')) if isinstance(current_account_data, dict) else 'BD'
            _gv = str(current_account_data.get('client_version', '1.132.21')) if isinstance(current_account_data, dict) else '1.132.21'
            for attempt in range(3):
                try:
                    acc = accept_team_invite(int(inviter), group_id, current_key, current_iv, region=_reg, game_version=_gv)
                    if writer and (not writer.is_closing()):
                        writer.write(acc)
                        await writer.drain()
                        try:
                            own_id = current_account_data.get('account_id', uid_str) if isinstance(current_account_data, dict) else uid_str
                            rdy = ready_for_game(int(own_id), current_key, current_iv, region=_reg)
                            writer.write(rdy)
                            await writer.drain()
                        except Exception:
                            pass
                        print_success(f'[SQUAD] {uid_str} accepted invite')
                        accepted = True
                        break
                except Exception as e:
                    print_warning(f'[SQUAD] {uid_str} accept err #{attempt + 1}: {e}')
                await asyncio.sleep(0.1)
            if accepted:
                await _team_member_join(uid_str, ts=ts, confirmed=False)
            return True
        return False
    except Exception as e:
        print_warning(f'[TEAM-IN {uid_str}] error: {e}')
        return False

async def _close_writer_fast(writer):
    if not writer:
        return
    try:
        writer.close()
        await asyncio.wait_for(writer.wait_closed(), timeout=0.35)
    except Exception:
        pass

async def functional_battle_royale(addrs, starter_packet, account_region, client_version, key, iv, account_id='', account_data=None, account_level=2, max_reconnects=10, group_id=None):
    ts = _get_team_state(group_id)
    reconnects = 0
    if not addrs or ':' not in str(addrs):
        addrs = '202.81.106.94:39699'
    ip, port = addrs.split(':')
    play_matches: List[asyncio.Task] = []
    no_response_count = 0
    search_attempts = 0
    last_start_time = 0.0
    uid_str = str(account_id)
    current_level = int(account_level or 2)
    consecutive_parse_failures = 0
    current_token = starter_packet
    current_key = key
    current_iv = iv
    current_account_data = account_data
    reconnect_count_total = 0
    region_index = 0
    current_search_region = str(account_region or 'BD').upper()
    _writer_ref = {'w': None}
    _team_active = {'flag': True}
    _search_started_at = {'t': None}
    session_loaded_at = time.time()
    instant_drops = 0
    conn_opened_at = 0.0
    _tcp_pkt_cache = None
    _tcp_pkt_bytes = bytes.fromhex(current_token) if current_token else b''
    _last_pm_refresh = {'t': 0.0}

    async def trigger_post_match_refresh():
        try:
            now_r = time.time()
            if now_r - _last_pm_refresh['t'] < 15.0:
                return
            _last_pm_refresh['t'] = now_r
            await asyncio.sleep(4.0)
            cd = bot_state.account_credentials.get(uid_str)
            if cd:
                await refresh_account_profile(cd)
            cb = getattr(bot_state, 'on_match_complete_cb', None)
            if cb:
                try:
                    await cb(uid_str)
                except Exception:
                    pass
        except Exception:
            pass

    async def _team_coordinator(my_epoch: int):
        try:
            wait_log_at = time.time()
            while _team_active['flag']:
                if MAX_TOTAL_MATCHES > 0 and bot_state.matches_started >= MAX_TOTAL_MATCHES:
                    return
                if bot_state.is_paused(uid_str) or ts.get('epoch') != my_epoch:
                    return
                async with ts['lock']:
                    n = len(ts['peers'])
                    is_leader = ts['leader_uid'] == uid_str
                if is_leader and n >= TEAM_BOTS:
                    await asyncio.sleep(0.1)
                    async with ts['lock']:
                        n = len(ts['peers'])
                        is_leader = ts['leader_uid'] == uid_str
                    if is_leader and n >= TEAM_BOTS:
                        break
                elif is_leader and time.time() - wait_log_at >= 15.0:
                    print_info(f'[SQUAD] Waiting for full squad ({n}/{TEAM_BOTS} online) before creating team...')
                    wait_log_at = time.time()
                await asyncio.sleep(0.05 if is_leader else 0.1)
            if not _team_active['flag'] or ts.get('epoch') != my_epoch:
                return
            hold_logged = False
            while MAX_CONCURRENT_MATCHES > 0 and _team_active['flag'] and (ts.get('epoch') == my_epoch):
                if bot_state.is_paused(uid_str):
                    return
                async with ts['lock']:
                    is_leader = ts['leader_uid'] == uid_str
                if not is_leader:
                    await asyncio.sleep(1.5)
                    continue
                _am = await _get_match_count(uid_str)
                if _am < MAX_CONCURRENT_MATCHES:
                    sync_wait_end = time.time() + 4.0
                    while _team_active['flag'] and ts.get('epoch') == my_epoch and (time.time() < sync_wait_end):
                        async with ts['lock']:
                            peer_ids = [p for p in ts['peers'].keys() if p != uid_str]
                        if not peer_ids:
                            break
                        all_peers_ready = True
                        for _p in peer_ids:
                            if await _get_match_count(_p) >= MAX_CONCURRENT_MATCHES:
                                all_peers_ready = False
                                break
                        if all_peers_ready:
                            break
                        await asyncio.sleep(0.4)
                    break
                if not hold_logged:
                    print_info(f'[SQUAD] {uid_str} holding at {_am}/{MAX_CONCURRENT_MATCHES} live matches')
                    hold_logged = True
                await asyncio.sleep(2.0)
            if not _team_active['flag'] or ts.get('epoch') != my_epoch:
                return
            async with ts['lock']:
                n = len(ts['peers'])
                if ts['leader_uid'] != uid_str or n < TEAM_BOTS:
                    return
            await asyncio.sleep(TEAM_READY_DELAY)
            print_info(f'[SQUAD] Forming team ({n}/{TEAM_BOTS} online) · Leader: {uid_str}')
            async with ts['lock']:
                ts['team_code'] = None
                ts['pk_code'] = None
                ts['searching'] = False
                ts['search_started_at'] = None
                ts['last_accept'] = {}
            own_id_num = None
            if current_account_data:
                own_id_num = current_account_data.get('account_id')
            if not own_id_num:
                try:
                    own_id_num = int(uid_str)
                except Exception:
                    own_id_num = 0
            try:
                pkt = create_team(current_key, current_iv, region=account_region, game_version=client_version)
                if _writer_ref['w'] and (not _writer_ref['w'].is_closing()):
                    _writer_ref['w'].write(pkt)
                    await _writer_ref['w'].drain()
                    await _team_member_reset(keep_leader=False, ts=ts)
                    await _team_member_join(uid_str, ts=ts, confirmed=True)
            except Exception as e:
                print_error(f'[SQUAD] create_team error: {e}')
            _cw_deadline = time.time() + 1.0
            await asyncio.sleep(0.15)
            while time.time() < _cw_deadline:
                if not _team_active['flag'] or ts.get('epoch') != my_epoch:
                    break
                async with ts['lock']:
                    if ts.get('team_code'):
                        break
                await asyncio.sleep(0.05)
            heartbeat_stop = asyncio.Event()
            ready_ev = asyncio.Event()
            ts['ready_event'] = ready_ev

            async def heartbeat_loop():
                while not heartbeat_stop.is_set():
                    try:
                        if _writer_ref['w'] and (not _writer_ref['w'].is_closing()):
                            pkt = team_fresh(int(own_id_num), current_key, current_iv, region=account_region)
                            _writer_ref['w'].write(pkt)
                            await _writer_ref['w'].drain()
                    except Exception:
                        pass
                    try:
                        await asyncio.wait_for(heartbeat_stop.wait(), timeout=TEAM_HEARTBEAT_INTERVAL)
                    except asyncio.TimeoutError:
                        pass
            hb_task = asyncio.create_task(heartbeat_loop())
            invite_start = time.time()
            cycle = 0
            while time.time() - invite_start < TEAM_INVITE_MAX_TIME:
                if not _team_active['flag'] or ts.get('epoch') != my_epoch or bot_state.is_paused(uid_str):
                    break
                cnt = await _team_member_count(ts=ts)
                if cnt >= TEAM_SIZE:
                    async with ts['lock']:
                        ts['failed_squad_attempts'] = 0
                    try:
                        bot_state.increment_group_created()
                    except Exception:
                        pass
                    print_success(f'[SQUAD] Full team ({cnt}/{TEAM_SIZE}) ready!')
                    break
                async with ts['lock']:
                    live_peers = dict(ts['peers'])
                invite_targets = []
                for peer_uid, info in live_peers.items():
                    if peer_uid == uid_str:
                        continue
                    pa = None
                    try:
                        pa = info['data'].get('account_id')
                    except Exception:
                        pass
                    invite_targets.append(int(pa or peer_uid))
                if USER_GAME_UID:
                    invite_targets.append(int(USER_GAME_UID))
                cycle += 1
                sent_any = False
                for tuid in invite_targets:
                    async with ts['members_lock']:
                        joined = str(tuid) in ts.get('confirmed_members', set()) or (str(tuid) in ts['members'] and cycle == 1)
                    if joined:
                        continue
                    try:
                        inv = invite_player_in_team(tuid, current_key, current_iv, region=account_region)
                        if _writer_ref['w'] and (not _writer_ref['w'].is_closing()):
                            _writer_ref['w'].write(inv)
                            await _writer_ref['w'].drain()
                            sent_any = True
                    except Exception as e:
                        if DEBUG_TEAM_PACKETS:
                            print_warning(f'[SQUAD] invite err: {e}')
                    await asyncio.sleep(0.02)
                if sent_any and (cycle == 1 or cycle % 4 == 0):
                    print_info(f'[SQUAD] Sent invites -> {cnt}/{TEAM_SIZE} joined (cycle #{cycle})')
                try:
                    await asyncio.wait_for(ready_ev.wait(), timeout=TEAM_INVITE_CYCLE_WAIT)
                except asyncio.TimeoutError:
                    pass
                if heartbeat_stop.is_set():
                    break
            final_cnt = await _team_member_count(ts=ts)
            heartbeat_stop.set()
            try:
                hb_task.cancel()
                await asyncio.gather(hb_task, return_exceptions=True)
            except Exception:
                pass
            if final_cnt < TEAM_SIZE:
                if _team_active['flag'] and ts.get('epoch') == my_epoch:
                    await _trigger_squad_recycle(ts, f'Incomplete squad ({final_cnt}/{TEAM_SIZE}) -> auto-rebuilding team', count_failure=True)
                return
            await asyncio.sleep(TEAM_FINAL_WAIT)
            search_logged = False
            incomplete_since = None
            last_start_sent_at = 0.0
            while _team_active['flag'] and ts.get('epoch') == my_epoch:
                try:
                    if MAX_TOTAL_MATCHES > 0 and bot_state.matches_started >= MAX_TOTAL_MATCHES:
                        break
                    if bot_state.is_paused(uid_str):
                        break
                    if MAX_CONCURRENT_MATCHES > 0 and await _get_match_count(uid_str) >= MAX_CONCURRENT_MATCHES:
                        _search_started_at['t'] = None
                        search_logged = False
                        last_start_sent_at = 0.0
                        await asyncio.sleep(1.0)
                        continue
                    async with ts['lock']:
                        if ts['leader_uid'] != uid_str:
                            break
                    _tcnt = await _team_member_count(ts=ts)
                    if _tcnt < TEAM_SIZE:
                        if incomplete_since is None:
                            incomplete_since = time.time()
                        elif time.time() - incomplete_since >= 2.0:
                            await _trigger_squad_recycle(ts, f'Member dropped ({_tcnt}/{TEAM_SIZE}) -> auto-rebuilding team', count_failure=True)
                            break
                        await asyncio.sleep(0.5)
                        continue
                    incomplete_since = None
                    now_t = time.time()
                    if not ts.get('searching') or now_t - last_start_sent_at >= 12.0:
                        oid = current_account_data.get('account_id', own_id_num) if current_account_data else own_id_num
                        try:
                            rdy = ready_for_game(int(oid), current_key, current_iv, region=account_region)
                            if _writer_ref['w'] and (not _writer_ref['w'].is_closing()):
                                _writer_ref['w'].write(rdy)
                                await _writer_ref['w'].drain()
                        except Exception as e:
                            if DEBUG_TEAM_PACKETS:
                                print_warning(f'[SQUAD] ready err: {e}')
                        await asyncio.sleep(0.15)
                        if await _team_member_count(ts=ts) < TEAM_SIZE:
                            continue
                        sm = start_match_team(int(oid), current_key, current_iv, region=account_region)
                        if _writer_ref['w'] and (not _writer_ref['w'].is_closing()):
                            _writer_ref['w'].write(sm)
                            await _writer_ref['w'].drain()
                            last_start_sent_at = time.time()
                            now_s = asyncio.get_running_loop().time()
                            if _search_started_at['t'] is None:
                                _search_started_at['t'] = now_s
                            async with ts['lock']:
                                if not ts.get('searching'):
                                    ts['active_search_id'] = int(ts.get('active_search_id', 0)) + 1
                                ts['searching'] = True
                                if ts.get('search_started_at') is None:
                                    ts['search_started_at'] = now_s
                            if not search_logged:
                                print_info(f'[SEARCH] Searching BR Ranked match ({current_search_region}, 4/4 squad, {int(MATCH_SEARCH_TIMEOUT)}s timeout)...')
                                search_logged = True
                            try:
                                for _puid in list(ts['peers'].keys()):
                                    _pam = await _get_match_count(_puid)
                                    if MAX_CONCURRENT_MATCHES <= 0 or _pam < MAX_CONCURRENT_MATCHES:
                                        bot_state.update_status(_puid, 'SEARCHING', _pam)
                            except Exception:
                                pass
                except Exception as e:
                    if DEBUG_TEAM_PACKETS:
                        print_warning(f'[SQUAD] start err: {e}')
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print_error(f'[SQUAD] coordinator error: {e}')

    async def _member_match_trigger(my_epoch: int):
        try:
            await asyncio.sleep(TEAM_READY_DELAY + TEAM_MEMBER_START_DELAY)
            while _team_active['flag'] and ts.get('epoch') == my_epoch:
                async with ts['lock']:
                    is_ldr = ts['leader_uid'] == uid_str
                _am = await _get_match_count(uid_str)
                if not is_ldr and (MAX_CONCURRENT_MATCHES <= 0 or _am < MAX_CONCURRENT_MATCHES):
                    break
                await asyncio.sleep(0.2 if is_ldr else 0.3)
            if not _team_active['flag'] or ts.get('epoch') != my_epoch:
                return
            my_id = current_account_data.get('account_id', uid_str) if current_account_data else uid_str
            last_ready_sent_at = 0.0
            while _team_active['flag'] and ts.get('epoch') == my_epoch:
                try:
                    if MAX_TOTAL_MATCHES > 0 and bot_state.matches_started >= MAX_TOTAL_MATCHES:
                        break
                    if bot_state.is_paused(uid_str):
                        break
                    async with ts['lock']:
                        if ts['leader_uid'] == uid_str:
                            await asyncio.sleep(0.5)
                            continue
                    if MAX_CONCURRENT_MATCHES > 0 and await _get_match_count(uid_str) >= MAX_CONCURRENT_MATCHES:
                        _search_started_at['t'] = None
                        last_ready_sent_at = 0.0
                        await asyncio.sleep(0.5)
                        continue
                    if await _team_member_count(ts=ts) < TEAM_SIZE:
                        last_ready_sent_at = 0.0
                        await asyncio.sleep(0.25)
                        continue
                    now_m = time.time()
                    if not ts.get('searching') and last_ready_sent_at == 0.0 or now_m - last_ready_sent_at >= 12.0:
                        if _writer_ref['w'] and (not _writer_ref['w'].is_closing()):
                            try:
                                rdy = ready_for_game(int(my_id), current_key, current_iv, region=account_region)
                                _writer_ref['w'].write(rdy)
                                await _writer_ref['w'].drain()
                                last_ready_sent_at = now_m
                                if ts.get('searching') and ts.get('search_started_at'):
                                    _search_started_at['t'] = ts.get('search_started_at')
                                try:
                                    bot_state.update_status(uid_str, 'SEARCHING', await _get_match_count(uid_str))
                                except Exception:
                                    pass
                            except Exception as e:
                                if DEBUG_TEAM_PACKETS:
                                    print_warning(f'[SQUAD] member ready err: {e}')
                except Exception:
                    pass
                await asyncio.sleep(0.5)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
    try:
        while True:
            writer = None
            gateway_ping_task = None
            team_coord_task = None
            member_trigger_task = None
            try:
                if bot_state.is_paused(uid_str):
                    try:
                        bot_state.update_status(uid_str, 'PAUSED', await _get_match_count(uid_str))
                    except Exception:
                        pass
                    await asyncio.sleep(2.0)
                    continue
                if current_account_data:
                    fresh = None
                    lookup_uid = str(current_account_data.get('auth_uid') or current_account_data.get('uid') or '')
                    if lookup_uid:
                        fresh = cache_get(lookup_uid)
                    if not fresh and current_account_data.get('auth_token'):
                        fresh = cache_get(f"tok_{current_account_data['auth_token'][:20]}")
                    if not fresh and current_account_data.get('account_id'):
                        fresh = cache_get(str(current_account_data['account_id']))
                    if fresh:
                        if time.time() - session_loaded_at >= TOKEN_CACHE_TTL:
                            print_warning(f'[FUNC] Session age >{TOKEN_CACHE_TTL}s for {uid_str} -> forcing fresh MajorLogin')
                            try:
                                if current_account_data.get('auth_uid'):
                                    cache_invalidate(str(current_account_data['auth_uid']))
                                if current_account_data.get('auth_token'):
                                    cache_invalidate(f"tok_{current_account_data['auth_token'][:20]}")
                                if current_account_data.get('account_id'):
                                    cache_invalidate(str(current_account_data['account_id']))
                            except Exception:
                                pass
                            raise ConnectionError('Cache expired')
                        current_account_data = fresh
                        if fresh.get('functional_addrs') and ':' in str(fresh['functional_addrs']):
                            ip, port = str(fresh['functional_addrs']).split(':', 1)
                        current_key = fresh['aes_ak']
                        current_iv = fresh['iv_i']
                        _pkt_k = (str(fresh['account_id']), str(fresh['token']), int(fresh['server_time']), bytes(current_key), bytes(current_iv), str(fresh.get('region', account_region)))
                        if _tcp_pkt_cache and _tcp_pkt_cache[0] == _pkt_k:
                            current_token = _tcp_pkt_cache[1]
                            _tcp_pkt_bytes = _tcp_pkt_cache[2]
                        else:
                            current_token = await build_tcp_startup_packet(fresh['account_id'], fresh['token'], fresh['server_time'], current_key, current_iv, region=fresh.get('region', account_region), typ='OnLine')
                            _tcp_pkt_bytes = bytes.fromhex(current_token)
                            _tcp_pkt_cache = (_pkt_k, current_token, _tcp_pkt_bytes)
                        session_loaded_at = time.time()
                        try:
                            lv = int(fresh.get('level', current_level) or current_level)
                            if lv != current_level:
                                current_level = lv
                        except Exception:
                            pass
                    elif not current_token or (reconnect_count_total > 0 and time.time() - session_loaded_at >= TOKEN_CACHE_TTL):
                        print_warning(f'[FUNC] Cache miss/expired {uid_str} -> re-login')
                        try:
                            if current_account_data.get('auth_uid'):
                                cache_invalidate(str(current_account_data['auth_uid']))
                            if current_account_data.get('auth_token'):
                                cache_invalidate(f"tok_{current_account_data['auth_token'][:20]}")
                        except Exception:
                            pass
                        raise ConnectionError('Cache expired')
                try:
                    if uid_str in bot_state.accounts:
                        ll = int(bot_state.accounts[uid_str].get('level', current_level) or current_level)
                        if ll != current_level:
                            print_info(f'[LEVEL] {uid_str}: {current_level} -> {ll}')
                            current_level = ll
                except Exception:
                    pass
                rip = await resolve_host_cloudflare(ip, fallback_tcp=True)
                reader, writer = await asyncio.wait_for(asyncio.open_connection(rip, int(port), family=socket.AF_INET), timeout=8.0)
                conn_opened_at = time.time()
                _writer_ref['w'] = writer
                raw_sock = writer.get_extra_info('socket')
                if raw_sock:
                    optimize_tcp_socket(raw_sock)
                await asyncio.sleep(bypass_hello_delay())
                writer.write(_tcp_pkt_bytes or bytes.fromhex(current_token))
                await writer.drain()
                try:
                    ka = await send_keep_alive(account_region)
                    if ka and (not writer.is_closing()):
                        writer.write(ka)
                        await asyncio.wait_for(writer.drain(), timeout=3)
                except Exception:
                    pass

                async def func_gateway_keepalive():
                    ka_bytes = await send_keep_alive(account_region)
                    while True:
                        await asyncio.sleep(bypass_ka_jitter(3.0))
                        try:
                            if writer and (not writer.is_closing()):
                                writer.write(ka_bytes)
                                await writer.drain()
                        except Exception:
                            break
                gateway_ping_task = asyncio.create_task(func_gateway_keepalive())
                connection_start_time = asyncio.get_running_loop().time()
                last_watchdog_check = connection_start_time
                _search_started_at['t'] = None
                search_attempts = 0
                if account_region:
                    current_search_region = str(account_region).upper()
                elif reconnect_count_total > 0 and reconnect_count_total % REGION_ROTATE_EVERY_N == 0:
                    region_index = (region_index + 1) % len(REGION_ROTATION_LIST)
                    current_search_region = REGION_ROTATION_LIST[region_index]
                    print_warning(f'[REGION ROTATE] {uid_str} -> {current_search_region}')
                else:
                    current_search_region = REGION_ROTATION_LIST[region_index]
                async with ts['lock']:
                    my_epoch = int(ts.get('epoch', 0))
                    my_relogin_epoch = int(ts.get('relogin_epoch', 0))
                    ts['peers'][uid_str] = {'writer': writer, 'data': current_account_data, 'key': current_key, 'iv': current_iv}
                    ts.setdefault('known_uids', set()).add(uid_str)
                    if len(ts['known_uids']) >= TEAM_BOTS:
                        ts['fixed_leader'] = min(ts['known_uids'])
                        ts['leader_uid'] = ts['fixed_leader']
                    elif ts.get('fixed_leader'):
                        ts['leader_uid'] = ts['fixed_leader']
                    elif ts['leader_uid'] is None or uid_str < str(ts['leader_uid']):
                        ts['leader_uid'] = uid_str
                print_success(f'[ONLINE] {uid_str} connected (Lv.{current_level} · {current_search_region})')
                if TEAM_MODE:
                    team_coord_task = asyncio.create_task(_team_coordinator(my_epoch))
                    member_trigger_task = asyncio.create_task(_member_match_trigger(my_epoch))
                else:
                    async with ts['lock']:
                        ts['active_search_id'] = int(ts.get('active_search_id', 0)) + 1
                    await start_game_battle_royale(current_search_region, client_version, writer, current_key, current_iv)
                    _search_started_at['t'] = asyncio.get_running_loop().time()
                    print_info(f'[SEARCH] Solo BR Ranked searching ({current_search_region})...')
                recv_buf = bytearray()

                async def _read_next_frame():
                    while True:
                        if len(recv_buf) >= 5:
                            if recv_buf[1] == 0:
                                flen = int.from_bytes(recv_buf[2:5], 'big')
                                total_len = 5 + flen
                                if 0 < flen <= 65536:
                                    while len(recv_buf) < total_len:
                                        more = await asyncio.wait_for(reader.read(8192), timeout=2.0)
                                        if not more:
                                            raise ConnectionError('closed')
                                        recv_buf.extend(more)
                                    frame = bytes(recv_buf[:total_len])
                                    del recv_buf[:total_len]
                                    return frame
                            frame = bytes(recv_buf)
                            recv_buf.clear()
                            return frame
                        if recv_buf:
                            try:
                                more = await asyncio.wait_for(reader.read(8192), timeout=0.15)
                                if not more:
                                    raise ConnectionError('closed')
                                recv_buf.extend(more)
                                continue
                            except asyncio.TimeoutError:
                                frame = bytes(recv_buf)
                                recv_buf.clear()
                                return frame
                        chunk = await asyncio.wait_for(reader.read(8192), timeout=1.0)
                        if not chunk:
                            raise ConnectionError('closed')
                        recv_buf.extend(chunk)
                while True:
                    if TEAM_MODE and int(ts.get('relogin_epoch', 0)) != my_relogin_epoch:
                        raise ConnectionError('Squad full offline reconnect')
                    if TEAM_MODE and int(ts.get('epoch', 0)) != my_epoch:
                        raise ConnectionError('Squad cycle recycle')
                    play_matches[:] = [m for m in play_matches if not m.done()]
                    active = await _get_match_count(uid_str)
                    if bot_state.is_paused(uid_str):
                        try:
                            bot_state.update_status(uid_str, 'PAUSED', active)
                        except Exception:
                            pass
                        await asyncio.sleep(1.0)
                        last_watchdog_check = asyncio.get_running_loop().time()
                        no_response_count = 0
                        continue
                    holding_max = MAX_CONCURRENT_MATCHES > 0 and active >= MAX_CONCURRENT_MATCHES
                    forming_team = TEAM_MODE and await _team_member_count(ts=ts) < TEAM_SIZE
                    if TEAM_MODE and (not forming_team) and ts.get('searching') and (_search_started_at['t'] is None):
                        _search_started_at['t'] = ts.get('search_started_at') or asyncio.get_running_loop().time()
                    limit_reached = MAX_TOTAL_MATCHES > 0 and bot_state.matches_started >= MAX_TOTAL_MATCHES
                    if limit_reached:
                        _search_started_at['t'] = None
                        for tk in (team_coord_task, member_trigger_task):
                            if tk and (not tk.done()):
                                tk.cancel()
                        st_label = 'IN_MATCH' if active > 0 else 'WAIT_END'
                    elif holding_max:
                        st_label = 'IN_MATCH'
                    elif _search_started_at['t'] is not None or (TEAM_MODE and ts.get('searching') and (not forming_team)):
                        st_label = 'SEARCHING'
                    elif active > 0:
                        st_label = 'IN_MATCH'
                    elif TEAM_MODE and forming_team:
                        st_label = 'IN_TEAM'
                    else:
                        st_label = 'ONLINE'
                    try:
                        bot_state.update_status(uid_str, st_label, active)
                    except Exception:
                        pass
                    now = asyncio.get_running_loop().time()
                    any_peer_holding = False
                    if MAX_CONCURRENT_MATCHES > 0 and TEAM_MODE and (forming_team or _search_started_at['t'] is None) and (not holding_max):
                        try:
                            async with ts['lock']:
                                _pids = list(ts['peers'].keys())
                            for _pid in _pids:
                                if await _get_match_count(_pid) >= MAX_CONCURRENT_MATCHES:
                                    any_peer_holding = True
                                    break
                        except Exception:
                            pass
                    waiting_peers = TEAM_MODE and len(ts['peers']) < TEAM_BOTS
                    if limit_reached or holding_max or any_peer_holding or waiting_peers:
                        connection_start_time = now
                        last_watchdog_check = now
                        no_response_count = 0
                    elif forming_team or _search_started_at['t'] is None:
                        no_response_count = 0
                        if now - connection_start_time >= MATCH_SEARCH_TIMEOUT + 30.0:
                            await _trigger_squad_recycle(ts, f'Team wait >{int(MATCH_SEARCH_TIMEOUT + 30)}s -> recycling squad', count_failure=True)
                            raise ConnectionError('Team wait recycle')
                    elif now - last_watchdog_check >= MATCH_WATCHDOG_CHECK:
                        last_watchdog_check = now
                        search_attempts += 1
                        s_start = ts.get('search_started_at') if TEAM_MODE and ts.get('searching') else _search_started_at['t']
                        sd = now - s_start if s_start is not None else 0.0
                        is_leader_now = not TEAM_MODE or ts.get('leader_uid') == uid_str
                        if sd >= MATCH_SEARCH_TIMEOUT and is_leader_now:
                            print_info(f'[SEARCH] Still searching {int(sd)}s / {int(MATCH_SEARCH_TIMEOUT)}s...')
                        if is_leader_now and (sd >= MATCH_SEARCH_TIMEOUT or search_attempts >= MAX_SEARCH_ATTEMPTS) or (not is_leader_now and sd >= MATCH_SEARCH_TIMEOUT + 15.0):
                            async with ts['lock']:
                                ts['consecutive_search_timeouts'] = int(ts.get('consecutive_search_timeouts', 0)) + 1
                                c_timeouts = ts['consecutive_search_timeouts']

                        MAX_MATCH_RETRIES = 4
                        if c_timeouts >= MAX_MATCH_RETRIES:
                                print_warning(f'[SEARCH] {c_timeouts}x search timeouts (4x45s) -> switching to ONLINE-ONLY mode until match completes')
                                async with ts['lock']:
                                    ts['consecutive_search_timeouts'] = 0
                                    ts['online_only_mode'] = True


                                _search_started_at['t'] = None
                                bot_state.update_status(uid_str, 'ONLINE (stuck-wait)')

                                while ts.get('online_only_mode'):
                                    await asyncio.sleep(5.0)

                                    if not ts.get('online_only_mode'):
                                        break
                                return
                        elif c_timeouts >= 2:
                                print_warning(f'[SEARCH] {c_timeouts}x search timeouts -> refreshing login session for squad')
                                async with ts['lock']:
                                    ts['consecutive_search_timeouts'] = 0
                                    for _pinfo in ts['peers'].values():
                                        _pd = _pinfo.get('data') or {}
                                        for _ck in (_pd.get('auth_uid'), _pd.get('account_id')):
                                            if _ck:
                                                cache_invalidate(str(_ck))
                                if current_account_data:
                                    for _ck in (current_account_data.get('auth_uid'), current_account_data.get('account_id')):
                                        if _ck:
                                            cache_invalidate(str(_ck))
                                await _trigger_squad_recycle(ts, f'No match in {int(MATCH_SEARCH_TIMEOUT)}s x{c_timeouts} -> refreshing session')
                                raise ConnectionError('Cache expired')
                        await _trigger_squad_recycle(ts, f'No match in {int(MATCH_SEARCH_TIMEOUT)}s -> recycling search (attempt {c_timeouts}/{MAX_MATCH_RETRIES})')
                        raise ConnectionError('Search timeout 90s - recycle')
                    try:
                        data = await _read_next_frame()
                    except asyncio.TimeoutError:
                        if not holding_max and (not forming_team) and (_search_started_at['t'] is not None):
                            no_response_count += 1
                            if TEAM_MODE:
                                if no_response_count > max(30, int(TEAM_IDLE_ITERS_TEAM * 0.3)):
                                    raise ConnectionError('Team idle timeout')
                            elif no_response_count > 36:
                                raise ConnectionError('idle')
                        continue
                    if not data:
                        raise ConnectionError('closed')
                    hex_data = data.hex()
                    pl = len(data)
                    no_response_count = 0
                    if DEBUG_TEAM_PACKETS and (not hex_data.startswith('0300')) and (not hex_data.startswith('0600')):
                        print_info(f'[RAW-IN {uid_str}] len={pl} prefix={hex_data[:24]}')
                    if hex_data.startswith('0600') and pl > 20:
                        await _process_social_packet(data, current_account_data, tag='MAIN')
                        continue
                    if hex_data.startswith('05') and pl > 10:
                        await _handle_team_invite(hex_data, pl, uid_str, current_account_data, current_key, current_iv, writer, ts=ts)
                        continue
                    if hex_data.startswith('0300') and 10 < pl < 30:
                        continue
                    if hex_data.startswith('0300') and pl >= 150:
                        print_success(f'[MATCH FOUND] {uid_str} ({current_search_region}) -> connecting UDP...')
                        async with ts['lock']:
                            _sid = int(ts.get('active_search_id', 0))
                            ts['searching'] = False
                            ts['search_started_at'] = None
                            ts['consecutive_search_timeouts'] = 0
                            ts['failed_squad_attempts'] = 0
                        _mkey = f"{group_id or uid_str}_s{_sid}"
                        _search_started_at['t'] = None
                        for tk in (team_coord_task, member_trigger_task):
                            if tk and (not tk.done()):
                                tk.cancel()
                        team_coord_task = None
                        member_trigger_task = None
                        _team_active['flag'] = False
                        try:
                            res = {}
                            try:
                                res = decode_protobuf_dict_safe(hex_data[10:])
                            except Exception:
                                res = {}
                            if not isinstance(res, dict) or ('5' not in res and '42' not in res):
                                for _moff in (10, 8, 6, 12, 4, 0):
                                    if _moff >= len(hex_data):
                                        continue
                                    try:
                                        _cand = decode_protobuf_dict_safe(hex_data[_moff:])
                                        if not (isinstance(_cand, dict) and ('5' in _cand or '42' in _cand)):
                                            _cand = _recursive_dict(Parser().parse(hex_data[_moff:]))
                                        if isinstance(_cand, dict) and ('5' in _cand or '42' in _cand):
                                            res = _cand
                                            break
                                    except Exception:
                                        pass
                            token = udp_key = match_code = server_ip_port = None
                            match_account_id = block_val = None
                            if '42' in res and 'data' in res['42']:
                                match_code = res['42']['data']
                            if '5' in res and 'data' in res['5']:
                                r5 = res['5']['data']
                                server_ip_port = r5.get('2', {}).get('data')
                                udp_key = r5.get('3', {}).get('data')
                                token = r5.get('4', {}).get('data')
                                if '42' in r5:
                                    match_code = r5['42']['data']
                            if '1' in res and 'data' in res['1']:
                                match_account_id = res['1']['data']
                            if '5' in res and 'data' in res['5']:
                                block_val = res['5']['data'].get('1', {}).get('data')
                            effective = match_account_id or account_id or 'BD_BOT'
                            if token and udp_key and match_code and server_ip_port:
                                try:
                                    async with ts['lock']:
                                        ts['pk_code'] = str(match_code)
                                        ts['team_code'] = str(match_code)
                                    if DEBUG_TEAM_PACKETS:
                                        print_colored(f'[PK] Room={match_code} Server={server_ip_port} Key={udp_key}', Colors.MAGENTA)
                                except Exception:
                                    pass
                                acc_tok = current_account_data.get('access_token', '') if current_account_data else ''
                                mid, mp = (BR_MODE_ID, BR_MAP_ID)
                                tag = 'BATTLE_ROYALE'
                                thunder, sharma = await build_match_startup_packets(token, udp_key, match_code, effective, block_val or 0, server_ip=server_ip_port, region=account_region, client_version=client_version, access_token=acc_tok, mode_id=mid, map_id=mp)
                                if not bot_state.claim_match_slot(MAX_TOTAL_MATCHES, match_key=_mkey):
                                    _search_started_at['t'] = None
                                    continue
                                match_index = await _inc_match(uid_str)
                                new_match = asyncio.create_task(play_game(server_ip_port, thunder, sharma, udp_key, match_code, effective, current_search_region, client_version, current_key, current_iv, match_index=match_index, on_match_complete=trigger_post_match_refresh, bot_uid=uid_str, match_key=_mkey))
                                register_match_task(uid_str, new_match)
                                if current_account_data and current_account_data.get('auth_uid'):
                                    register_match_task(str(current_account_data['auth_uid']), new_match)
                                play_matches.append(new_match)
                                consecutive_parse_failures = 0
                                active_now = match_index
                                try:
                                    bot_state.update_status(uid_str, 'IN_MATCH', active_now)
                                except Exception:
                                    pass
                                _mcap = f'{active_now}/{MAX_CONCURRENT_MATCHES}' if MAX_CONCURRENT_MATCHES > 0 else f'{active_now} live'
                                print_success(f'[MATCH FOUND] {uid_str} ({current_search_region}) -> {server_ip_port} | Match #{match_index} ({_mcap}) · Instant reconnect')
                                async with ts['lock']:
                                    ts['peers'].pop(uid_str, None)
                                await _team_member_leave(uid_str, ts=ts)
                                await _close_writer_fast(writer)
                                await asyncio.sleep(NEW_MATCH_DELAY)
                                reconnects = 0
                                reconnect_count_total += 1
                                break
                            else:
                                consecutive_parse_failures += 1
                                print_warning(f'[FUNC] Non-match big pkt #{consecutive_parse_failures}')
                                if consecutive_parse_failures >= MAX_CONSECUTIVE_PARSE_FAILURES:
                                    consecutive_parse_failures = 0
                                await _close_writer_fast(writer)
                                await asyncio.sleep(NON_MATCH_RECONNECT_DELAY)
                                break
                        except Exception as e:
                            print_error(f'[FUNC] Match parse: {e}')
                            consecutive_parse_failures += 1
                            await _close_writer_fast(writer)
                            await asyncio.sleep(NON_MATCH_RECONNECT_DELAY)
                            break
                    if 30 <= pl <= 40:
                        continue
            except asyncio.CancelledError:
                print_warning(f'[FUNC] Cancelled — cancel {len(play_matches)} UDP')
                for m in play_matches:
                    if not m.done():
                        m.cancel()
                if play_matches:
                    await asyncio.gather(*play_matches, return_exceptions=True)
                play_matches.clear()
                if gateway_ping_task:
                    gateway_ping_task.cancel()
                async with ts['lock']:
                    ts['peers'].pop(uid_str, None)
                    if not ts.get('fixed_leader') and ts['leader_uid'] == uid_str:
                        ts['leader_uid'] = min(ts['peers'].keys()) if ts['peers'] else None
                        if DEBUG_TEAM_PACKETS and ts['leader_uid']:
                            print_info(f"[TEAM] new leader: {ts['leader_uid']}")
                await _team_member_leave(uid_str, ts=ts)
                raise
            except Exception as e:
                if gateway_ping_task:
                    gateway_ping_task.cancel()
                err_s = str(e)
                is_clean_recycle = 'recycle' in err_s.lower() or 'search timeout' in err_s.lower()
                if not is_clean_recycle:
                    print_warning(f'[RECONNECT] {uid_str}: {err_s}')
                play_matches[:] = [m for m in play_matches if not m.done()]
                await _close_writer_fast(writer)
                if 'Squad full offline reconnect' in err_s:
                    try:
                        bot_state.update_status(uid_str, 'OFFLINE', await _get_match_count(uid_str))
                    except Exception:
                        pass
                    await asyncio.sleep(1.5)
                    break
                if 'Cache expired' in err_s:
                    print_warning(f'[LOGIN] Refreshing session for {uid_str}')
                    break
                if conn_opened_at and time.time() - conn_opened_at < 4.0 and (not is_clean_recycle):
                    instant_drops += 1
                    if instant_drops >= 3:
                        print_warning(f'[LOGIN] {uid_str} dropped immediately {instant_drops}x -> invalidating cache & re-logging in')
                        try:
                            if current_account_data:
                                for ck in (current_account_data.get('auth_uid'), current_account_data.get('account_id')):
                                    if ck:
                                        cache_invalidate(str(ck))
                        except Exception:
                            pass
                        break
                elif conn_opened_at and time.time() - conn_opened_at >= 10.0:
                    instant_drops = 0
                if is_clean_recycle:
                    reconnects = 0
                    await asyncio.sleep(0.1)
                    continue
                reconnect_count_total += 1
                reconnects += 1
                if reconnects > max_reconnects:
                    reconnects = 0
                    await asyncio.sleep(0.5)
                    continue
                await asyncio.sleep(bypass_human_reconnect_delay(reconnects))
            finally:
                _team_active['flag'] = False
                for tk in (team_coord_task, member_trigger_task):
                    if tk and (not tk.done()):
                        tk.cancel()
                        try:
                            await tk
                        except (asyncio.CancelledError, Exception):
                            pass
                if gateway_ping_task:
                    gateway_ping_task.cancel()
                await _close_writer_fast(writer)
                async with ts['lock']:
                    ts['peers'].pop(uid_str, None)
                    if not ts.get('fixed_leader') and ts['leader_uid'] == uid_str:
                        ts['leader_uid'] = min(ts['peers'].keys()) if ts['peers'] else None
                        if DEBUG_TEAM_PACKETS and ts['leader_uid']:
                            print_info(f"[TEAM] new leader: {ts['leader_uid']}")
                await _team_member_leave(uid_str, ts=ts)
                _team_active['flag'] = True
    except asyncio.CancelledError:
        for m in play_matches:
            if not m.done():
                m.cancel()
        if play_matches:
            await asyncio.gather(*play_matches, return_exceptions=True)
        play_matches.clear()
        raise

async def informational(addrs, starter_packet, key, iv, region='ID', max_reconnects=3):
    reconnects = 0
    if not addrs or ':' not in str(addrs):
        return
    ip, port = addrs.split(':')
    if str(port) == '39699':
        return
    while True:
        writer = None
        ping_task = None
        try:
            rip = await resolve_host_cloudflare(ip, fallback_tcp=True)
            reader, writer = await asyncio.wait_for(asyncio.open_connection(rip, int(port), family=socket.AF_INET), timeout=8.0)
            rs = writer.get_extra_info('socket')
            if rs:
                optimize_tcp_socket(rs)
            writer.write(bytes.fromhex(starter_packet))
            await writer.drain()
            reconnects = 0
            try:
                ka = await send_keep_alive(region)
                if ka and (not writer.is_closing()):
                    writer.write(ka)
                    await asyncio.wait_for(writer.drain(), timeout=3)
            except Exception:
                pass

            async def info_ka():
                ka = await send_keep_alive(region)
                while True:
                    await asyncio.sleep(bypass_ka_jitter(8.0))
                    try:
                        if writer and (not writer.is_closing()):
                            writer.write(ka)
                            await writer.drain()
                    except Exception:
                        break
            ping_task = asyncio.create_task(info_ka())
            while True:
                data = await reader.read(8192)
                if not data:
                    raise ConnectionError('closed')
        except asyncio.CancelledError:
            if ping_task:
                ping_task.cancel()
            if writer:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:
                    pass
            raise
        except Exception:
            if ping_task:
                ping_task.cancel()
            if writer:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:
                    pass
            reconnects += 1
            if reconnects > max_reconnects:
                await asyncio.sleep(3)
                reconnects = 0
            else:
                await asyncio.sleep(1)

def _register_credentials(ad):
    try:
        acc_id = str(ad['account_id'])
        bot_state.account_credentials[acc_id] = ad
        if ad.get('auth_uid'):
            bot_state.account_credentials[str(ad['auth_uid'])] = ad
        if ad.get('auth_token'):
            bot_state.account_credentials[f"tok_{ad['auth_token'][:20]}"] = ad
    except Exception:
        pass

async def refresh_account_profile(ad_or_uid):
    try:
        if isinstance(ad_or_uid, str):
            uid = str(ad_or_uid)
            ad = bot_state.account_credentials.get(uid)
        else:
            ad = ad_or_uid
            uid = str(ad.get('account_id')) if ad else '?'
        if not ad:
            return
        url = ad.get('server_url')
        token = ad.get('token')
        rel = ad.get('release_version')
        payload = ad.get('login_payload_data')
        if not (url and token and rel and payload):
            return
        res = await send_getlogin(payload, url, token, rel)
        if not res:
            return
        rp, dd = res

        def _si(v, d):
            try:
                if v is None or v == '':
                    return d
                return int(v)
            except Exception:
                return d
        level = _si(get_proto_field(dd, 6, None), None)
        exp = _si(get_proto_field(dd, 7, None), None)
        likes = _si(get_proto_field(dd, 8, None), None)
        try:
            nick = rp.nickname or get_proto_field(dd, 4, '') or ''
        except Exception:
            nick = ''
        if level is None and exp is None:
            return
        level = level if level is not None else 1
        exp = exp if exp is not None else 0
        likes = likes if likes is not None else 0
        acc_id = str(ad['account_id'])
        old_lv = 0
        old_ex = 0
        try:
            if acc_id in bot_state.accounts:
                old_lv = int(bot_state.accounts[acc_id].get('level', 0) or 0)
                old_ex = int(bot_state.accounts[acc_id].get('exp', 0) or 0)
        except Exception:
            pass
        try:
            bot_state.update_exp(acc_id, exp, level)
        except Exception:
            pass
        if likes > 0 and acc_id in bot_state.accounts:
            bot_state.accounts[acc_id]['likes'] = likes
        if nick and acc_id in bot_state.accounts:
            bot_state.accounts[acc_id]['nickname'] = nick
        _update_cache_profile(ad, level, exp)
        ad['level'] = level
        ad['exp'] = exp
        if likes > 0:
            ad['likes'] = likes
        if nick:
            ad['nickname'] = nick
        pass
    except Exception:
        pass

async def process_account_uid_pass(uid, password, region_hint=None):
    cached = cache_get(uid)
    if cached and cached.get('token') and cached.get('access_token'):
        if DEBUG_TEAM_PACKETS:
            print_success(f'[CACHE] {uid} loaded')
        acc_id = str(cached['account_id'])
        bot_state.register_account(uid=acc_id, nickname=cached.get('nickname', f'Player_{acc_id}'), region=cached.get('region', 'BD'), level=cached.get('level', 1), exp=cached.get('exp', 0), likes=cached.get('likes', 0), token=cached.get('token'), auth_uid=str(uid))
        _register_credentials(cached)
        return cached
    print_info(f'[LOGIN] UID {uid}...')
    try:
        region_hint = str(region_hint or 'BD').upper()
        lang_hint = REGION_LANG.get(region_hint, 'en')
        vc = await version_config(region_hint)
        if not vc:
            return None
        rel, cv, su, _gop_1, _app_ver = vc
        tg = await get_access_token(uid, password)
        if tg == 'BANNED':
            return 'BANNED'
        if not tg:
            return None
        oid, at, pf = tg
        dev = get_device_for_account(uid)
        lpd_gl = None
        try:
            ml_payload, gl_payload = await get_payload(at, oid, str(pf), cv, lang_code=lang_hint, region=region_hint, uid_hint=uid)
            lpd = ml_payload
            lpd_gl = gl_payload
        except Exception:
            lpd = await build_majorlogin_payload(oid, at, pf, cv, dev, region=region_hint)
        if not lpd:
            return None
        mresp = await send_majorlogin(lpd, rel, su)
        if mresp == 'BANNED':
            return 'BANNED'
        if mresp is None:
            return None
        eff_region = mresp.region or region_hint or get_proto_field(None, 3, 'ID')
        eff_srv_url = _normalize_server_url(mresp.url, eff_region)
        gl = await send_getlogin(lpd_gl or lpd, eff_srv_url, mresp.token, rel)
        if gl is None:
            return None
        rp, dd = gl
        acc_id = str(mresp.account_id)
        level = int(get_proto_field(dd, 6, 1) or 1)
        exp = int(get_proto_field(dd, 7, 0) or 0)
        likes = int(get_proto_field(dd, 8, 0) or 0)
        nick = rp.nickname or get_proto_field(dd, 4, f'Player_{acc_id}')
        region = mresp.region or get_proto_field(dd, 3, 'ID')
        eff_srv_url = _normalize_server_url(eff_srv_url, region)
        bot_state.register_account(uid=acc_id, nickname=nick, region=region, level=level, exp=exp, likes=likes, token=mresp.token, auth_uid=str(uid))
        print_success(f'[OK] {acc_id} | {nick} | Lvl{level} | BATTLE ROYALE')
        ad = {'account_id': mresp.account_id, 'nickname': nick, 'region': region, 'level': level, 'exp': exp, 'likes': likes, 'open_id': oid, 'access_token': at, 'platform': str(pf), 'token': mresp.token, 'server_time': mresp.server_time, 'aes_ak': mresp.aes_ak, 'iv_i': mresp.iv_i, 'functional_addrs': rp.functional_addrs or get_proto_field(dd, 14), 'informational_addrs': rp.informational_addrs or get_proto_field(dd, 32), 'release_version': rel, 'client_version': cv, 'server_url': eff_srv_url, 'login_host': str(su), 'login_payload_data': lpd_gl or lpd, 'auth_type': 'guest', 'auth_uid': uid, 'auth_password': password}
        _register_credentials(ad)
        cache_set(uid, ad)
        return ad
    except Exception as e:
        print_error(f'process_account_uid_pass: {e}')
        traceback.print_exc()
        return None

async def process_account_token(access_token):
    cache_key = f'tok_{access_token[:20]}'
    cached = cache_get(cache_key)
    if cached:
        acc_id = str(cached['account_id'])
        bot_state.register_account(uid=acc_id, nickname=cached.get('nickname', f'Player_{acc_id}'), region=cached.get('region', 'ID'), level=cached.get('level', 1), exp=cached.get('exp', 0), likes=cached.get('likes', 0))
        _register_credentials(cached)
        return cached
    print_info('[LOGIN] Token...')
    try:
        vc = await version_config()
        if not vc:
            return None
        rel, cv, su, _gop_1, _app_ver = vc
        import requests
        url = f'https://100067.connect.garena.com/oauth/token/inspect?token={access_token}'
        hdrs = {'User-Agent': 'GarenaMSDK/4.0.19P4(G011A ;Android 9;en;US;)'}
        resp = await asyncio.to_thread(requests.get, url, headers=hdrs, timeout=10)
        d = resp.json()
        if 'error' in d:
            return None
        oid = d.get('open_id')
        pf = d.get('platform', 4)
        if not oid:
            return None
        dev = get_device_for_account(oid)
        lpd, lpd_gl = await get_payload(access_token, oid, str(pf), cv, region='ID', uid_hint=oid)
        if not lpd:
            return None
        mresp = await send_majorlogin(lpd, rel, su)
        if mresp == 'BANNED':
            return 'BANNED'
        if mresp is None:
            return None
        gl = await send_getlogin(lpd_gl or lpd, mresp.url, mresp.token, rel)
        if gl is None:
            return None
        rp, dd = gl
        acc_id = str(mresp.account_id)
        level = int(get_proto_field(dd, 6, 1) or 1)
        exp = int(get_proto_field(dd, 7, 0) or 0)
        likes = int(get_proto_field(dd, 8, 0) or 0)
        nick = rp.nickname or get_proto_field(dd, 4, f'Player_{acc_id}')
        region = mresp.region or get_proto_field(dd, 3, 'ID')
        bot_state.register_account(uid=acc_id, nickname=nick, region=region, level=level, exp=exp, likes=likes, token=mresp.token)
        ad = {'account_id': mresp.account_id, 'nickname': nick, 'region': region, 'level': level, 'exp': exp, 'likes': likes, 'open_id': oid, 'access_token': access_token, 'platform': str(pf), 'token': mresp.token, 'server_time': mresp.server_time, 'aes_ak': mresp.aes_ak, 'iv_i': mresp.iv_i, 'functional_addrs': rp.functional_addrs or get_proto_field(dd, 14), 'informational_addrs': rp.informational_addrs or get_proto_field(dd, 32), 'release_version': rel, 'client_version': cv, 'server_url': mresp.url, 'login_payload_data': lpd, 'auth_type': 'token', 'auth_token': access_token}
        _register_credentials(ad)
        cache_set(cache_key, ad)
        return ad
    except Exception as e:
        print_error(f'process_account_token: {e}')
        return None

async def run_account_worker(ad, label, group_id=None, clan_id=None):
    acc_id = str(ad['account_id'])
    info_task = None
    exp_task = None
    ping_task = None
    cap_task = None
    if not ad.get('token'):
        print_warning(f'[CACHE] {label} missing JWT token -> re-login')
        cache_invalidate(str(ad.get('auth_uid') or label))
        return
    try:
        reg = ad.get('region', 'ID')
        ad['server_url'] = _normalize_server_url(ad.get('server_url'), reg)
        tcp_online = await build_tcp_startup_packet(ad['account_id'], ad['token'], ad['server_time'], ad['aes_ak'], ad['iv_i'], region=reg, typ='OnLine')
        tcp_chat = await build_tcp_startup_packet(ad['account_id'], ad['token'], ad['server_time'], ad['aes_ak'], ad['iv_i'], region=reg, typ='ChaT')
        _target_clan = str(clan_id or CLAN_ID or '').strip()
        if (AUTO_JOIN_CLAN or bool(clan_id)) and _target_clan:
            _auid = str(ad.get('auth_uid') or acc_id)
            with _clan_file_lock:
                _done = set()
                if os.path.exists(CLAN_STATE_FILE):
                    try:
                        with open(CLAN_STATE_FILE, 'r', encoding='utf-8') as _cf:
                            _done = set(json.load(_cf))
                    except Exception:
                        _done = set()
            if _auid in _done:
                print_info(f'[CLAN] {_auid} already in clan (saved) - skip')
            else:
                _okj = False
                for _ct in range(2):
                    try:
                        await asyncio.sleep(1.0 if _ct == 0 else 15.0)
                        _okj, _errj = await join_clan(ad['token'], _target_clan, region_hint=reg, server_url=ad.get('server_url'))
                        if _okj:
                            break
                        if 'ALREADY_IN' in str(_errj).upper():
                            print_info(f'[CLAN] {_auid} already in a clan - done')
                            _okj = True
                            break
                    except Exception as _ce:
                        print_warning(f'[CLAN] {_ce}')
                if _okj:
                    with _clan_file_lock:
                        _done2 = set()
                        if os.path.exists(CLAN_STATE_FILE):
                            try:
                                with open(CLAN_STATE_FILE, 'r', encoding='utf-8') as _cf:
                                    _done2 = set(json.load(_cf))
                            except Exception:
                                _done2 = set()
                        _done2.add(_auid)
                        try:
                            with open(CLAN_STATE_FILE, 'w', encoding='utf-8') as _cf:
                                json.dump(sorted(_done2), _cf)
                        except Exception:
                            pass
        if USER_GAME_UID:

            async def _cap_friend_loop():
                while True:
                    await asyncio.sleep(20)
                    try:
                        _url = f"{ad['server_url'].rstrip('/')}/ConfirmFriendRequest"
                        _pl = bytes.fromhex(encrypt_api(create_proto({'1': int(USER_GAME_UID), '2': int(acc_id)}).hex()))
                        _hd = {'authorization': f"Bearer {ad['token']}", 'host': ad['server_url'].replace('https://', '').split('/')[0], 'x-ga': 'v1 1', 'content-type': 'application/x-www-form-urlencoded', 'accept-encoding': 'deflate, gzip', 'releaseversion': str(ad.get('release_version', 'OB55')), 'user-agent': 'UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)', 'accept': '*/*', 'x-unity-version': '2018.4.12f1'}
                        await client.post(_url, headers=_hd, content=_pl, timeout=8.0)
                    except Exception:
                        pass
            cap_task = asyncio.create_task(_cap_friend_loop())
        info_task = None
        if ad.get('informational_addrs') and ad['informational_addrs'] != ad.get('functional_addrs'):
            try:
                info_task = asyncio.create_task(informational(ad['informational_addrs'], tcp_chat, ad['aes_ak'], ad['iv_i'], region=reg))
            except Exception:
                info_task = None
        if ENABLE_HTTP_PING:
            _phost = str(ad.get('login_host') or PING_URL).rstrip('/')
            _purl = _phost if _phost.endswith('/Ping') else _phost + '/Ping'
            ping_task = asyncio.create_task(ping_worker(acc_id, ad['token'], ad.get('release_version', 'OB55'), region=reg, ping_url=_purl))
            if DEBUG_TEAM_PACKETS:
                print_success(f'[PING] Started {acc_id}')

        async def exp_refresher():
            try:
                f = bot_state.account_credentials.get(acc_id)
                if f:
                    await refresh_account_profile(f)
            except Exception:
                pass
            while True:
                await asyncio.sleep(EXP_REFRESH_INTERVAL + random.uniform(-3.0, 3.0))
                try:
                    f = bot_state.account_credentials.get(acc_id)
                    if f:
                        await refresh_account_profile(f)
                except Exception:
                    pass
        exp_task = asyncio.create_task(exp_refresher())
        await functional_battle_royale(ad['functional_addrs'], tcp_online, ad.get('region', 'BD'), ad.get('client_version', '1.132.21'), ad['aes_ak'], ad['iv_i'], account_id=acc_id, account_data=ad, account_level=int(ad.get('level', 2) or 2), group_id=group_id)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print_error(f'run_account_worker {label}: {e}')
    finally:
        for t in (info_task, exp_task, ping_task, cap_task):
            if t and (not t.done()):
                t.cancel()
        for t in (info_task, exp_task, ping_task, cap_task):
            if t:
                try:
                    await t
                except Exception:
                    pass

async def account_loop_guest(uid, password, region_override=None, clan_override=None, group_id=None):
    while True:
        try:
            print_info(f'[LOGIN] Guest {uid}...')
            try:
                bot_state.update_status(str(uid), 'CONNECTING', None)
            except Exception:
                pass
            ad = await process_account_uid_pass(uid, password, region_hint=region_override)
            if ad == 'BANNED':
                print_error(f'[BANNED] Account {uid} permanently banned — stopping worker')
                try:
                    bot_state.update_status(str(uid), 'ERROR')
                except Exception:
                    pass
                break
            if not ad:
                print_error(f'Login failed {uid}, retry 2s')
                try:
                    bot_state.update_status(str(uid), 'ERROR')
                except Exception:
                    pass
                await asyncio.sleep(2)
                continue
            if region_override:
                ad['region'] = region_override
            if ad.get('account_id'):
                bot_state.register_account(uid=str(ad['account_id']), nickname=ad.get('nickname', f"Player_{ad['account_id']}"), region=ad.get('region', 'BD'), level=ad.get('level', 1), exp=ad.get('exp', 0), likes=ad.get('likes', 0), token=ad.get('token'), auth_uid=str(uid))
            await run_account_worker(ad, uid, group_id=group_id, clan_id=clan_override)
            print_warning(f'Session end {uid}, reconnect 0.15s')
            await asyncio.sleep(0.15)
        except asyncio.CancelledError:
            print_warning(f'Worker {uid} stopped')
            cancel_matches_for_uid(uid)
            try:
                bot_state.update_status(str(uid), 'OFFLINE', 0)
            except Exception:
                pass
            break
        except Exception as e:
            print_error(f'Error {uid}: {e}, retry 1.5s')
            await asyncio.sleep(1.5)

async def account_loop_token(token):
    label = token[:10]
    while True:
        try:
            ad = await process_account_token(token)
            if not ad:
                print_error('Login token fail, retry 2s')
                await asyncio.sleep(2)
                continue
            acc_id = str(ad['account_id'])
            await run_account_worker(ad, acc_id)
            await asyncio.sleep(0.15)
        except asyncio.CancelledError:
            print_warning(f'Token {label} stopped')
            break
        except Exception as e:
            print_error(f'Token error: {e}, retry 1.5s')
            await asyncio.sleep(1.5)

async def _live_dashboard_loop(region: str, total_bots: int, clan_id: str):
    W = 36
    border_colors = ["\033[1;93m", "\033[1;96m"]
    tick = 0
    sys.stdout.write("\033[2J\033[H\033[?25l")
    sys.stdout.flush()

    def _row(bc: str, vis: str, col: str):
        v = vis[:W - 1]
        pad = max(0, W - 1 - len(v))
        return f"{bc}┃\033[0m {col}{' ' * pad}{bc}┃\033[0m"

    def _sep(bc: str):
        return f"{bc}┣{'━' * W}┫\033[0m"

    try:
        while True:
            bc = border_colors[tick % len(border_colors)]
            online, groups, started, completed = bot_state.get_dashboard_stats()
            elapsed = int(time.time() - getattr(bot_state, "started_at", time.time()))
            hh, rem = divmod(elapsed, 3600)
            mm, ss = divmod(rem, 60)
            uptime_str = f"{hh:02d}:{mm:02d}:{ss:02d}"
            clan_txt = (clan_id if clan_id else "SKIPPED")[:24]

            lines = [
                "\033[2J\033[H",
                f"{bc}┏{'━' * W}┓\033[0m",
                _row(bc, "  "+ADMIN_NAME[:30], "\033[1;97m  "+ADMIN_NAME[:30]+"\033[0m"),
                _row(bc, f" Region: {region:<4} | Up: {uptime_str}", f" \033[90mRegion:\033[96m {region:<4} \033[90m| \033[90mUp:\033[97m {uptime_str}\033[0m"),
                _row(bc, f" Guild : {clan_txt}", f" \033[90mGuild :\033[93m {clan_txt}\033[0m"),
                _sep(bc),
                _row(bc, " LIVE SUMMARY", "\033[1;93m LIVE SUMMARY\033[0m"),
                _row(bc, f"  Online Bots    : {online} / {total_bots}", f"  \033[97mOnline Bots    : \033[1;92m{online} \033[90m/ \033[97m{total_bots}\033[0m"),
                _row(bc, f"  Groups Created : {groups}", f"  \033[97mGroups Created : \033[1;96m{groups}\033[0m"),
                _row(bc, f"  Match Started  : {started} / {MAX_TOTAL_MATCHES}", f"  \033[97mMatch Started  : \033[1;93m{started} \033[90m/ \033[97m{MAX_TOTAL_MATCHES}\033[0m"),
                _row(bc, f"  Match Complete : {completed}", f"  \033[97mMatch Complete : \033[1;95m{completed}\033[0m"),
                _row(bc, f"  Total Glory    : {GLORY_COUNT}", f"  \033[97mTotal Glory    : \033[1;92m{GLORY_COUNT}\033[0m"),
                _row(bc, f"  Full Reconnect : {bot_state.reconnect_cycles}", f"  \033[97mFull Reconnect : \033[1;94m{bot_state.reconnect_cycles}\033[0m"),
                _sep(bc),
                _row(bc, " SQUAD ACTIVITY", "\033[1;96m SQUAD ACTIVITY\033[0m"),
            ]

            active_squads = [
                (gid, ts) for gid, ts in sorted(_team_states.items())
                if not (gid == "default" and len(_team_states) > 1)
            ]
            if not active_squads:
                lines.append(_row(bc, "  Waiting for squads...", "\033[90m  Waiting for squads...\033[0m"))
            else:
                for gid, ts in active_squads:
                    pn = len(ts.get("peers", {}))
                    mn = len(ts.get("members", set()))
                    fn = int(ts.get("failed_squad_attempts", 0))
                    searching = bool(ts.get("searching"))
                    in_match_n = sum(
                        1 for puid in ts.get("peers", {}).keys()
                        if "IN_MATCH" in str((bot_state.accounts.get(puid) or {}).get("status", "")).upper()
                    )
                    if MAX_TOTAL_MATCHES > 0 and started >= MAX_TOTAL_MATCHES:
                        act = "Limit Reached! Waiting..."
                        ac = "\033[92m"
                    elif pn == 0:
                        act = "Offline / Reconnecting..."
                        ac = "\033[91m"
                    elif pn < TEAM_BOTS:
                        act = f"Bots Connecting ({pn}/{TEAM_BOTS})"
                        ac = "\033[93m"
                    elif mn < TEAM_SIZE:
                        act = f"Making Group ({mn}/{TEAM_SIZE})"
                        ac = "\033[96m"
                    elif searching:
                        act = "Searching BR Match..."
                        ac = "\033[95m"
                    elif in_match_n > 0:
                        act = f"Playing Match ({in_match_n}/{TEAM_BOTS})"
                        ac = "\033[92m"
                    else:
                        act = "Group Ready, Starting..."
                        ac = "\033[92m"

                    gid_s = gid.upper()[:28]
                    act_s = act[:27]
                    lines.append(_row(bc, f"  [{gid_s}]", f"  \033[1;97m[{gid_s}]\033[0m"))
                    lines.append(_row(bc, f"   On:{pn}/{TEAM_BOTS} Grp:{mn}/{TEAM_SIZE} Fail:{fn}/{MAX_SQUAD_FAILS_RECONNECT}", f"   \033[90mOn:\033[97m{pn}/{TEAM_BOTS} \033[90mGrp:\033[96m{mn}/{TEAM_SIZE} \033[90mFail:\033[93m{fn}/{MAX_SQUAD_FAILS_RECONNECT}\033[0m"))
                    lines.append(_row(bc, f"   Now: {act_s}", f"   \033[90mNow: {ac}{act_s}\033[0m"))

            lines.append(_sep(bc))
            lines.append(_row(bc, " BOTS LIVE STATUS", "\033[1;95m BOTS LIVE STATUS\033[0m"))
            if not bot_state.accounts:
                lines.append(_row(bc, "  Logging in accounts...", "\033[90m  Logging in accounts...\033[0m"))
            else:
                for idx_b, (buid, info) in enumerate(list(bot_state.accounts.items())[:12], 1):
                    lv = int(info.get("level") or 1)
                    st = str(info.get("status") or "OFFLINE").upper()
                    if "IN_TEAM" in st:
                        st_s = "IN_TEAM"
                    elif "JOINING" in st:
                        st_s = "JOINING"
                    else:
                        st_s = st[:10]
                    if "IN_MATCH" in st:
                        sc = "\033[92m"
                    elif "SEARCH" in st:
                        sc = "\033[95m"
                    elif "TEAM" in st or "ONLINE" in st:
                        sc = "\033[96m"
                    elif "OFFLINE" in st or "ERROR" in st:
                        sc = "\033[91m"
                    else:
                        sc = "\033[93m"
                    b_id = str(buid)[-10:]
                    b_v = f" {idx_b:>2}. {b_id:<10} Lv{lv:<2} {st_s:<10}"
                    b_c = f" \033[90m{idx_b:>2}.\033[97m {b_id:<10} \033[93mLv{lv:<2} {sc}{st_s:<10}\033[0m"
                    lines.append(_row(bc, b_v, b_c))

            lines.append(_sep(bc))
            lines.append(_row(bc, " Live Sync: 3s | Logs: Hidden", "\033[90m Live Sync: \033[92m3s \033[90m| Logs: \033[96mHidden\033[0m"))
            lines.append(f"{bc}┗{'━' * W}┛\033[0m")

            sys.stdout.write("\n".join(lines) + "\n")
            sys.stdout.flush()
            tick += 1
            await asyncio.sleep(3.0)
    except asyncio.CancelledError:
        sys.stdout.write("\033[?25h\033[0m\n")
        sys.stdout.flush()
        raise


# ===================== PREMIUM TERMINAL UI (animated) =====================
import unicodedata as _ud, shutil as _shutil, re as _re_ui
from collections import deque as _deque

_UI_LOG = _deque(maxlen=300)          # every log line, newest last: (ts, level, text)
_UI_ANSI = _re_ui.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
_UI_SPIN = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"
_UI_BARS = " ▁▂▃▄▅▆▇█"
_UI_LVL = {  # level -> (icon, colour)
    "success": ("✔", "\033[92m"), "error": ("✘", "\033[91m"), "warning": ("▲", "\033[93m"),
    "info": ("●", "\033[96m"), "glory": ("★", "\033[1;95m"), "match": ("⚔", "\033[1;93m"),
}

def _ui_push(level, text):
    try:
        t = str(text).replace("\n", " ").strip()
        if not t:
            return
        low = t.lower()
        if level in ("success", "info"):
            if "glory" in low: level = "glory"
            elif "match" in low: level = "match"
        _UI_LOG.append((time.strftime("%H:%M:%S"), level, t))
    except Exception:
        pass

def _ui_vlen(s):
    n = 0
    for ch in _UI_ANSI.sub("", s):
        if _ud.combining(ch) or ch in "​‌‍️":
            continue
        n += 2 if _ud.east_asian_width(ch) in ("W", "F") else 1
    return n

def _ui_clip(s, w):
    """clip plain-or-ansi text to visible width w"""
    out, n, i = [], 0, 0
    while i < len(s):
        m = _UI_ANSI.match(s, i)
        if m:
            out.append(m.group(0)); i = m.end(); continue
        ch = s[i]
        cw = 0 if (_ud.combining(ch) or ch in "​‌‍️") else (2 if _ud.east_asian_width(ch) in ("W", "F") else 1)
        if n + cw > w:
            break
        out.append(ch); n += cw; i += 1
    return "".join(out) + "\033[0m"

def _ui_grad(text, tick=0, pal=(196, 202, 208, 214, 220, 226, 118, 51, 45, 39, 63, 129, 201)):
    out = []
    for i, ch in enumerate(text):
        if ch == " " or _ud.combining(ch):
            out.append(ch); continue
        out.append(f"\033[1;38;5;{pal[(i + tick) % len(pal)]}m{ch}")
    return "".join(out) + "\033[0m"

def _ui_width():
    try:
        w = _shutil.get_terminal_size((60, 30)).columns
    except Exception:
        w = 60
    return max(44, min(w - 1, 72))

def _ui_height():
    try:
        return _shutil.get_terminal_size((60, 30)).lines
    except Exception:
        return 30

def _ui_bar(frac, width=14, tick=0):
    frac = max(0.0, min(1.0, frac))
    full = int(frac * width)
    s = ""
    for i in range(width):
        if i < full:
            s += f"\033[38;5;{40 + (i * 6) // max(width, 1)}m█"
        else:
            s += "\033[90m░"
    return s + "\033[0m"

def _ui_spark(vals, width=16):
    vals = list(vals)[-width:]
    if not vals:
        return "\033[90m" + "▁" * width + "\033[0m"
    hi = max(max(vals), 1)
    return "\033[96m" + "".join(_UI_BARS[min(8, int(v * 8 / hi))] for v in vals).rjust(width, "▁") + "\033[0m"

def _ui_box(width, rows, tick=0, title=None):
    """rows: list of str (ansi ok) or ('sep',) ; returns list of lines with a rainbow-pulsing frame"""
    pal = (196, 208, 220, 118, 51, 63, 129, 201)
    def c(i): return f"\033[1;38;5;{pal[(i + tick) % len(pal)]}m"
    inner = width - 2
    top = "┏" + "━" * inner + "┓"
    out = ["".join(c(i) + ch for i, ch in enumerate(top)) + "\033[0m"]
    for r in rows:
        if r == ("sep",):
            line = "┣" + "━" * inner + "┫"
            out.append("".join(c(i) + ch for i, ch in enumerate(line)) + "\033[0m")
            continue
        r = _ui_clip(r, inner - 1)
        pad = max(0, inner - 1 - _ui_vlen(r))
        out.append(f"{c(0)}┃\033[0m {r}{' ' * pad}{c(width)}┃\033[0m")
    bot = "┗" + "━" * inner + "┛"
    out.append("".join(c(i) + ch for i, ch in enumerate(bot)) + "\033[0m")
    return out

async def _ui_intro():
    """animated boot banner: gradient sweep, typewriter admin name, loading bar"""
    try:
        if not sys.stdout.isatty():
            return
        w = _ui_width()
        logo = ["█▀█ █▀█ █▀█ ▀█▀ ▀▄▀", "█▀▄ █▄█ █▄█  █  █ █"]
        sys.stdout.write("\033[?25l\033[2J\033[H")
        for t in range(26):
            sys.stdout.write("\033[H\n")
            for ln in logo:
                sys.stdout.write("   " + _ui_grad(ln, t * 2) + "\033[K\n")
            sys.stdout.write("\033[K\n")
            shown = ADMIN_NAME[: max(0, int(len(ADMIN_NAME) * min(1.0, t / 14)))]
            sys.stdout.write("   " + _ui_grad(shown, t) + ("\033[5m▌\033[0m" if t < 14 else "") + "\033[K\n\n")
            frac = t / 25
            bar = _ui_bar(frac, min(30, w - 14))
            sys.stdout.write(f"   {bar} \033[97m{int(frac * 100):>3}%\033[0m {_UI_SPIN[t % len(_UI_SPIN)]}\033[K\n")
            stage = ("loading engine", "decoding modules", "linking protobuf", "ready")[min(3, t // 7)]
            sys.stdout.write(f"   \033[90m{stage}...\033[0m\033[K\n")
            sys.stdout.flush()
            await asyncio.sleep(0.05)
        sys.stdout.write("\033[?25h\033[0m\n")
        sys.stdout.flush()
    except Exception:
        try: sys.stdout.write("\033[?25h\033[0m")
        except Exception: pass

_UI_HIST = {"glory": _deque(maxlen=40), "match": _deque(maxlen=40)}

async def _live_dashboard_loop(region: str, total_bots: int, clan_id: str):
    tick = 0
    t0 = getattr(bot_state, "started_at", time.time())
    g0 = int(GLORY_COUNT)
    last_g, last_m, last_hist = g0, 0, time.time()
    sys.stdout.write("\033[2J\033[H\033[?25l")
    sys.stdout.flush()
    try:
        while True:
            w = _ui_width()
            h = _ui_height()
            online, groups, started, completed = bot_state.get_dashboard_stats()
            el = int(time.time() - t0)
            hh, rem = divmod(el, 3600); mm, ss = divmod(rem, 60)
            gl = int(GLORY_COUNT)
            hrs = max(el / 3600.0, 1 / 3600.0)
            if time.time() - last_hist >= 5:
                _UI_HIST["glory"].append(gl - last_g); _UI_HIST["match"].append(completed - last_m)
                last_g, last_m, last_hist = gl, completed, time.time()
            sp = _UI_SPIN[tick % len(_UI_SPIN)]
            pulse = "\033[1;92m●\033[0m" if (tick // 3) % 2 == 0 else "\033[92m○\033[0m"
            clan_txt = clan_id if clan_id else "SKIPPED"

            rows = [
                " " + _ui_grad(ADMIN_NAME, tick),
                f" \033[1;96m{sp}\033[0m \033[97mBR GLORY ENGINE\033[0m  {pulse} \033[90mLIVE\033[0m",
                ("sep",),
                f" \033[90mRegion \033[96m{region:<4}\033[90m│ Uptime \033[97m{hh:02d}:{mm:02d}:{ss:02d}\033[90m│ Guild \033[93m{clan_txt}\033[0m",
                ("sep",),
                f" \033[1;93mLIVE SUMMARY\033[0m",
                f"  \033[97mBots online \033[0m{_ui_bar(online / max(total_bots, 1), 12)} \033[1;92m{online}\033[90m/\033[97m{total_bots}\033[0m",
                f"  \033[97mGroups      \033[1;96m{groups:<5}\033[97m Reconnects \033[1;94m{bot_state.reconnect_cycles}\033[0m",
                f"  \033[97mMatches     \033[1;93m{started:<5}\033[97m Completed  \033[1;95m{completed}\033[0m",
                f"  \033[97mGlory       \033[1;92m{gl:<5}\033[97m (+{gl - g0} this run, ~{int((gl - g0) / hrs)}/hr)\033[0m",
                f"  \033[90mglory/5s \033[0m{_ui_spark(_UI_HIST['glory'])}  \033[90mmatch \033[0m{_ui_spark(_UI_HIST['match'], 10)}",
                ("sep",),
                " \033[1;96mSQUADS\033[0m",
            ]
            squads = [(g, ts) for g, ts in sorted(_team_states.items()) if not (g == "default" and len(_team_states) > 1)]
            if not squads:
                rows.append(f"  \033[90m{sp} waiting for squads...\033[0m")
            for gid, ts in squads[:6]:
                pn = len(ts.get("peers", {})); mn = len(ts.get("members", set()))
                srch = bool(ts.get("searching"))
                inm = sum(1 for p in ts.get("peers", {}).keys()
                          if "IN_MATCH" in str((bot_state.accounts.get(p) or {}).get("status", "")).upper())
                if pn == 0: act, ac = "offline / reconnecting", "\033[91m"
                elif pn < TEAM_BOTS: act, ac = f"connecting {pn}/{TEAM_BOTS}", "\033[93m"
                elif mn < TEAM_SIZE: act, ac = f"making group {mn}/{TEAM_SIZE}", "\033[96m"
                elif srch: act, ac = f"searching match {sp}", "\033[95m"
                elif inm: act, ac = f"playing match {inm}/{TEAM_BOTS}", "\033[92m"
                else: act, ac = "group ready", "\033[92m"
                rows.append(f"  \033[1;97m{str(gid).upper()[:14]:<14}\033[0m {ac}{act}\033[0m")
            accs = list(bot_state.accounts.values())
            if accs:
                rows += [("sep",), f" \033[1;95mACCOUNTS\033[0m \033[90m({len(accs)})\033[0m"]
                for a in accs[:8]:
                    st = str(a.get("status", "OFFLINE")).upper()
                    ic, col = (("⚔", "\033[92m") if "MATCH" in st else ("●", "\033[96m") if st not in ("OFFLINE", "CONNECTING", "ERROR", "PAUSED") else ("○", "\033[90m") if st != "ERROR" else ("✘", "\033[91m"))
                    nm = str(a.get("nickname") or a.get("uid"))[:14]
                    rows.append(f"  {col}{ic}\033[0m \033[97m{nm:<14}\033[0m \033[90mLv\033[93m{str(a.get('level','?')):<3}\033[0m {col}{st[:12]}\033[0m")
            # log panel: fill the rest of the screen
            fixed = len(rows) + 4
            n_log = max(4, min(14, h - fixed - 3))
            rows += [("sep",), f" \033[1;92mLIVE LOG\033[0m \033[90m(last {n_log} of {len(_UI_LOG)})\033[0m"]
            logs = list(_UI_LOG)[-n_log:]
            for ts_, lv, tx in logs:
                ic, col = _UI_LVL.get(lv, _UI_LVL["info"])
                rows.append(f" \033[90m{ts_}\033[0m {col}{ic} {tx}\033[0m")
            for _ in range(n_log - len(logs)):
                rows.append("")
            rows += [("sep",), f" \033[90mevent: \033[0m\033[97m{str(getattr(bot_state, 'last_event', ''))[:w - 14]}\033[0m"]

            frame = _ui_box(w, rows, tick)
            sys.stdout.write("\033[H" + "\033[K\n".join(frame) + "\033[K\n\033[J")
            sys.stdout.flush()
            tick += 1
            await asyncio.sleep(0.25)
    except asyncio.CancelledError:
        raise
    finally:
        try:
            sys.stdout.write("\033[?25h\033[0m")
            sys.stdout.flush()
        except Exception:
            pass


async def main():
    global TEAM_SIZE, TEAM_BOTS, USER_GAME_UID, CLAN_ID, AUTO_JOIN_CLAN, _UI_DASHBOARD_ACTIVE
    bot_state.started_at = time.time()
    loop = asyncio.get_running_loop()
    await _ui_intro()

    async def _ask(prompt: str) -> str:
        return (await loop.run_in_executor(None, input, prompt)).strip()

    W = 42
    bc = "\033[1;93m"

    def _srow(vis: str, col: str):
        v = vis[:W - 1]
        pad = max(0, W - 1 - len(v))
        return f"{bc}┃\033[0m {col}{' ' * pad}{bc}┃\033[0m"

    print(f"{bc}┏{'━' * W}┓\033[0m")
    print(_srow("  "+ADMIN_NAME+" · SETUP", "\033[1;96m  "+ADMIN_NAME+" \033[93m· SETUP\033[0m"))
    print(f"{bc}┣{'━' * W}┫\033[0m")
    print(_srow("  Select Your Country / Region:", "\033[97m  Select Your Country / Region:\033[0m"))
    print(_srow("    [1] Bangladesh (BD)", "\033[92m    [1] Bangladesh (BD)\033[0m"))
    print(_srow("    [2] India (IND)", "\033[95m    [2] India (IND)\033[0m"))
    print(f"{bc}┗{'━' * W}┛\033[0m")

    _reg_choice = (await _ask("\033[96m > Choice (1/2) [1]: \033[0m")).lower()
    if _reg_choice.startswith("2") or "ind" in _reg_choice:
        _region = "IND"
        print("\033[92m [OK] Region: India (IND)\033[0m\n")
    else:
        _region = "BD"
        print("\033[92m [OK] Region: Bangladesh (BD)\033[0m\n")

    print(f"{bc}┏{'━' * W}┓\033[0m")
    print(_srow("Accounts:", "\033[97mAccounts:\033[0m"))
    print(_srow("  [1] Generate RootX accounts (max 4)", "\033[96m  [1] Generate RootX accounts (max 4)\033[0m"))
    print(_srow("  [2] Enter UID:PASSWORD manually", "\033[92m  [2] Enter UID:PASSWORD manually\033[0m"))
    print(f"{bc}┗{'━' * W}┛\033[0m")

    _acc_mode = (await _ask("\033[95m > Choice (1/2) [1]: \033[0m")).strip()
    _gen_count = 0
    _manual = []
    if _acc_mode.startswith("2"):
        print("\033[96m Enter accounts as UID:PASSWORD, one per line. Empty line = done.\033[0m")
        while True:
            _ln = (await _ask("\033[93m > \033[0m")).strip()
            if not _ln:
                break
            _p = _ln.replace("|", ":").replace(",", ":").split(":", 1)
            if len(_p) == 2 and _p[0].strip().isdigit() and _p[1].strip():
                _manual.append({"uid": _p[0].strip(), "password": _p[1].strip()})
                print(f"\033[92m [+] added {_p[0].strip()} ({len(_manual)})\033[0m")
            else:
                print("\033[91m [!] format: UID:PASSWORD\033[0m")
    else:
        _c = (await _ask("\033[95m > How many? (1-4) [4]: \033[0m")).strip()
        _gen_count = max(1, min(int(_c), 4)) if _c.isdigit() else 4

    print(f"\n{bc}┏{'━' * W}┓\033[0m")
    print(_srow("Guild (Clan) Join Setup:", "\033[97mGuild (Clan) Join Setup:\033[0m"))
    print(_srow("  Enter Guild UID or 0 to skip", "\033[96m  Enter Guild UID or 0 to skip\033[0m"))
    print(f"{bc}┗{'━' * W}┛\033[0m")

    _clan = await _ask("\033[93m > Guild UID (0 to skip) [0]: \033[0m")
    if _clan.isdigit() and _clan != "0":
        CLAN_ID, AUTO_JOIN_CLAN = _clan, True
        print(f"\033[92m [OK] Guild ID: {_clan}\033[0m\n")
    else:
        CLAN_ID, AUTO_JOIN_CLAN = "", False
        print("\033[93m [OK] Guild Join: Skipped\033[0m\n")

    TEAM_SIZE = 4
    TEAM_BOTS = 4
    USER_GAME_UID = ""

    _accs = []
    if _gen_count > 0:
        _gen = 0
        try:
            _gen = await auto_generate_accounts(_gen_count, region=_region)
        except Exception as _ge:
            print_error(f"[GEN] Failed: {_ge}")
        if _gen < _gen_count:
            print_error(f"[GEN] Only {_gen}/{_gen_count} accounts created. Stopping.")
            return
        _accs = list(_GEN_SESSION_ACCS)[-_gen:]
    else:
        _accs = list(_manual)
        if not _accs:
            print_error("[BOOT] No accounts entered.")
            return

    await asyncio.sleep(0.6)
    _UI_DASHBOARD_ACTIVE = True
    dash_task = asyncio.create_task(_live_dashboard_loop(_region, len(_accs), CLAN_ID))

    for idx, acc in enumerate(_accs):
        if acc.get("uid") and acc.get("password"):
            u = str(acc["uid"])
            gid = f"squad_{(idx // TEAM_BOTS) + 1}"
            t = asyncio.create_task(
                account_loop_guest(u, acc["password"], region_override=_region, group_id=gid)
            )
            bot_state.account_workers[u] = t
        await asyncio.sleep(0.15)

    all_completed = False
    done_streak = 0
    try:
        while True:
            await asyncio.sleep(1)

            if MAX_TOTAL_MATCHES > 0 and bot_state.matches_started >= MAX_TOTAL_MATCHES:
                live_m = await _get_total_match_count()
                live_t = sum(len(s) for s in _active_match_tasks.values())
                if live_m == 0 and live_t == 0:
                    done_streak += 1
                    if done_streak >= 2:
                        all_completed = True
                        break
                else:
                    done_streak = 0

    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        _UI_DASHBOARD_ACTIVE = False
        dash_task.cancel()
        for t in list(bot_state.account_workers.values()):
            t.cancel()
        await asyncio.gather(dash_task, *bot_state.account_workers.values(), return_exceptions=True)
        try:
            await client.aclose()
        except Exception:
            pass
        if all_completed:
            W = 42
            bc = "\033[1;92m"
            def _crow(vis: str, col: str):
                v = vis[:W - 1]
                pad = max(0, W - 1 - len(v))
                return f"{bc}┃\033[0m {col}{' ' * pad}{bc}┃\033[0m"
            print("\033[2J\033[H\033[?25h", end="")
            print(f"{bc}┏{'━' * W}┓\033[0m")
            print(_crow("            ALL COMPLETE!", "\033[1;92m            ALL COMPLETE!\033[0m"))
            print(f"{bc}┣{'━' * W}┫\033[0m")
            print(_crow(f"   Match Started  :  {bot_state.matches_started}", f"   \033[97mMatch Started  :  \033[93m{bot_state.matches_started}\033[0m"))
            print(_crow(f"   Match Complete :  {bot_state.matches_completed}", f"   \033[97mMatch Complete :  \033[95m{bot_state.matches_completed}\033[0m"))
            print(_crow(f"   Total Glory    :  {GLORY_COUNT}", f"   \033[97mTotal Glory    :  \033[92m{GLORY_COUNT}\033[0m"))
            print(_crow("   Closing terminal...", "\033[96m   Closing terminal...\033[0m"))
            print(f"{bc}┗{'━' * W}┛\033[0m", flush=True)
            await asyncio.sleep(1.5)
        else:
            print_warning("Shutting down...")
            print_success("Closed.")
if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print_warning('stopped')

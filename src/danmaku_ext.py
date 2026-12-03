# -*- coding: utf-8 -*-
"""
B站 / 斗鱼 直播弹幕抓取模块

与 danmaku.py（抖音弹幕）共用同一套落盘格式（.danmaku.jsonl / .srt / .ass）和字幕渲染，
只是连接方式和消息解析不同。两平台的协议实现均按公开协议文档自行编写，不依赖第三方实现。

B站：
    1. GET https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo?type=0&id={真实房间号}
       取 token 与 host_list（请求需带 buvid3 Cookie，否则返回 -352）
    2. 连接 wss://{host}:{wss_port}/sub，发送认证包(op=7)，之后每 30 秒发心跳包(op=2)
    3. 二进制包头为大端 struct '>IHHII'：包长 u32、头长 u16、版本 u16、操作码 u32、序号 u32
       消息包 op=5，ver=0 明文 JSON，ver=2 zlib 压缩，ver=3 brotli 压缩，解压后内含多个子包
斗鱼：
    1. 连接 wss://danmuproxy.douyu.com:850{1..6}/，无需 Cookie
    2. 发送 loginreq、joingroup(gid=-9999)，之后每 45 秒发心跳 mrkl
    3. 二进制包头为小端 12 字节：包长 i32、包长 i32、类型 i16(689 客户端/690 服务端)、加密 i8、保留 i8
       消息体为 STT 文本（type@=chatmsg/rid@=.../nn@=昵称/txt@=内容/），转义 @S→/、@A→@
"""

import hashlib
import json
import os
import random
import re
import struct
import threading
import time
import urllib.parse
import zlib
from datetime import datetime
from typing import Optional

from .logger import logger
from .danmaku import DanmakuRecorder, SUBTITLE_PREFIX, clean_base_path

try:
    import websocket
except ImportError:  # pragma: no cover
    websocket = None

try:
    import brotli  # 可选：B站 ver=3 的 brotli 压缩；没有安装时请求 zlib(ver=2)
except ImportError:  # pragma: no cover
    brotli = None

try:
    import requests
except ImportError:  # pragma: no cover
    requests = None

# 在抖音弹幕的前缀表上补充 B站 / 斗鱼特有的消息类型
SUBTITLE_PREFIX.update({
    'super_chat': '【SC】',
    'guard': '【舰长】',
    'fans_club': '【粉丝团】',
})

USER_AGENT = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
              '(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36')
BILIBILI_DANMU_INFO_API = 'https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo'
BILIBILI_ROOM_INIT_API = 'https://api.live.bilibili.com/room/v1/Room/room_init'
BILIBILI_SPI_API = 'https://api.bilibili.com/x/frontend/finger/spi'
BILIBILI_NAV_API = 'https://api.bilibili.com/x/web-interface/nav'
# getDanmuInfo 接口需要 wbi 签名（否则返回 -352），这是 wbi 的混淆表
WBI_MIXIN_KEY_ENC_TAB = [
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35, 27, 43, 5, 49,
    33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13, 37, 48, 7, 16, 24, 55, 40,
    61, 26, 17, 0, 1, 60, 51, 30, 4, 22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11,
    36, 20, 34, 44, 52,
]
_wbi_keys = {'mixin_key': '', 'ts': 0}
DOUYU_DANMU_HOSTS = [f'wss://danmuproxy.douyu.com:{port}/' for port in range(8501, 8507)]
DOUYU_GIFT_LIST_API = 'https://gift.douyucdn.cn/api/gift/v2/web/list?rid={rid}'

_buvid_cache = {'value': '', 'ts': 0}
_douyu_gift_names: dict = {}
_douyu_gift_lock = threading.Lock()


def _http_get_json(url: str, cookie: str = '', proxy: Optional[str] = None, timeout: int = 15) -> dict:
    if requests is None:
        raise RuntimeError('缺少 requests 模块')
    headers = {'User-Agent': USER_AGENT, 'Referer': 'https://live.bilibili.com/'}
    if cookie:
        headers['Cookie'] = cookie
    proxies = {'http': proxy, 'https': proxy} if proxy else None
    resp = requests.get(url, headers=headers, proxies=proxies, timeout=timeout)
    return resp.json()


def resolve_bilibili_room_id(room_id: str, cookie: str = '', proxy: Optional[str] = None) -> str:
    """B站短号转真实房间号，失败时原样返回。"""
    try:
        data = _http_get_json(f'{BILIBILI_ROOM_INIT_API}?id={room_id}', cookie, proxy)
        if data.get('code') == 0:
            return str((data.get('data') or {}).get('room_id') or room_id)
    except Exception as e:
        logger.debug(f'B站房间号解析失败: {e}')
    return str(room_id)


def get_buvid3(cookie: str = '', proxy: Optional[str] = None) -> str:
    """优先用配置 Cookie 里的 buvid3，没有就向 B站申请一个（getDanmuInfo 接口要求有 buvid3）。"""
    m = re.search(r'buvid3=([^;\s]+)', cookie or '')
    if m:
        return m.group(1)
    if _buvid_cache['value'] and time.time() - _buvid_cache['ts'] < 6 * 3600:
        return _buvid_cache['value']
    try:
        data = _http_get_json(BILIBILI_SPI_API, cookie, proxy)
        value = str((data.get('data') or {}).get('b_3') or '')
        if value:
            _buvid_cache.update(value=value, ts=time.time())
            return value
    except Exception as e:
        logger.debug(f'申请 buvid3 失败: {e}')
    return ''


def get_wbi_mixin_key(cookie: str = '', proxy: Optional[str] = None) -> str:
    """取 wbi 签名用的 mixin_key（每天轮换，这里缓存 2 小时）。"""
    if _wbi_keys['mixin_key'] and time.time() - _wbi_keys['ts'] < 7200:
        return _wbi_keys['mixin_key']
    data = _http_get_json(BILIBILI_NAV_API, cookie, proxy)
    wbi_img = (data.get('data') or {}).get('wbi_img') or {}
    img_key = str(wbi_img.get('img_url') or '').rsplit('/', 1)[-1].split('.')[0]
    sub_key = str(wbi_img.get('sub_url') or '').rsplit('/', 1)[-1].split('.')[0]
    if img_key and sub_key:
        raw = img_key + sub_key
        _wbi_keys.update(mixin_key=''.join(raw[i] for i in WBI_MIXIN_KEY_ENC_TAB)[:32], ts=time.time())
    return _wbi_keys['mixin_key']


def wbi_sign(params: dict, mixin_key: str) -> str:
    """按 B站 wbi 规则给请求参数签名，返回排序后的 query string（含 wts、w_rid）。"""
    params = {k: ''.join(ch for ch in str(v) if ch not in "!'()*") for k, v in params.items()}
    params['wts'] = int(time.time())
    query = urllib.parse.urlencode(dict(sorted(params.items())))
    return f'{query}&w_rid={hashlib.md5((query + mixin_key).encode()).hexdigest()}'


def parse_douyu_stt(text: str) -> list:
    """解析斗鱼 STT 文本，一条消息一个 dict。"""
    result = []
    for raw in text.split('\0'):
        raw = raw.strip('/')
        if not raw:
            continue
        item = {}
        for part in re.split(r'(?<!@S)/', raw):
            key, sep, value = part.partition('@=')
            if sep:
                item[key.strip()] = value.replace('@S', '/').replace('@A', '@')
        if item:
            result.append(item)
    return result


def _load_douyu_gift_names(rid: str) -> dict:
    """斗鱼礼物消息只带礼物 id，名称要从礼物列表接口查一次（进程内缓存）。"""
    with _douyu_gift_lock:
        if _douyu_gift_names:
            return _douyu_gift_names
        try:
            data = _http_get_json(DOUYU_GIFT_LIST_API.format(rid=rid))
            gifts = ((data.get('data') or {}).get('giftList')) or []
            for g in gifts:
                if g.get('id') is not None and g.get('name'):
                    _douyu_gift_names[str(g['id'])] = g['name']
        except Exception as e:
            logger.debug(f'获取斗鱼礼物列表失败: {e}')
        return _douyu_gift_names


class LiveDanmakuRecorder(DanmakuRecorder):
    """B站 / 斗鱼 弹幕抓取器：复用抖音弹幕的落盘与字幕生成，只替换连接和解析部分。"""

    platform = 'B站'

    def __init__(self, room_id: str, save_file_path: str, anchor_name: str = '',
                 cookie: Optional[str] = None, formats=('json',), proxy: Optional[str] = None,
                 sync_start: Optional[datetime] = None, subtitle_max_lines: int = 4,
                 subtitle_duration: float = 5.0, subtitle_mode: str = 'scroll',
                 playres: tuple = (1920, 1080), subtitle_types: tuple | list | None = None,
                 gift_min_diamond: float = 0.0, subtitle_font_size: int = 40):
        # 父类在没有 cookie 时会向抖音申请 ttwid，这里不需要，传个占位值跳过
        super().__init__(room_id, save_file_path, anchor_name, cookie or '-', formats, proxy, sync_start,
                         subtitle_max_lines, subtitle_duration, subtitle_mode, playres,
                         subtitle_types, gift_min_diamond, subtitle_font_size)
        self.platform_cookie = cookie or ''
        self._backoff = 1

    # ------------------------------------------------------------------ 对外接口

    def start(self) -> bool:
        if websocket is None:
            logger.warning('弹幕抓取未启动：缺少 websocket-client，请执行 pip install websocket-client')
            return False
        os.makedirs(os.path.dirname(self.base_path) or '.', exist_ok=True)
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run, name=f'danmaku_{self.platform}_{self.room_id}', daemon=True)
        self._thread.start()
        logger.info(f'{self.anchor_name} {self.platform}弹幕抓取已启动，保存至 {self.jsonl_path}')
        return True

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._session_loop()
            except Exception as e:
                if self._stop_event.is_set():
                    break
                logger.warning(f'{self.anchor_name} {self.platform}弹幕连接断开: {e}，{self._backoff} 秒后重连')
            if self._stop_event.is_set():
                break
            time.sleep(self._backoff)
            self._backoff = min(self._backoff * 2, 60)
        self._ws = None

    def _ws_kwargs(self) -> dict:
        kwargs = {'timeout': 10, 'header': [f'User-Agent: {USER_AGENT}']}
        proxy = (self.proxy or '').strip()
        m = re.match(r'(?:http://)?([\w.\-]+):(\d+)', proxy)
        if m:
            kwargs['http_proxy_host'] = m.group(1)
            kwargs['http_proxy_port'] = int(m.group(2))
        return kwargs

    def _make_record(self, msg_type: str, user: str, user_id, content: str,
                     ts: Optional[float] = None, extra: Optional[dict] = None) -> dict:
        ts_ms = int(ts * 1000) if ts else int(time.time() * 1000)
        try:
            dt = datetime.fromtimestamp(ts_ms / 1000)
        except (OSError, ValueError, OverflowError):
            ts_ms = int(time.time() * 1000)
            dt = datetime.fromtimestamp(ts_ms / 1000)
        if self.sync_start is not None:
            base = self.sync_start
        else:
            if self._base_time is None:
                self._base_time = dt
            base = self._base_time
        record = {
            'type': msg_type,
            'time': dt.strftime('%Y-%m-%d %H:%M:%S'),
            'ts': ts_ms,
            'offset': round(max((dt - base).total_seconds(), 0.0), 3),
            'user': user or '',
            'user_id': str(user_id or ''),
            'content': content,
        }
        if extra:
            record.update(extra)
        return record

    def _session_loop(self) -> None:  # 由子类实现
        raise NotImplementedError


class BilibiliDanmakuRecorder(LiveDanmakuRecorder):

    platform = 'B站'

    def _get_danmu_info(self) -> dict:
        buvid = get_buvid3(self.platform_cookie, self.proxy)
        cookie = f'buvid3={buvid}' if buvid else ''
        query = wbi_sign({'id': self.room_id, 'type': 0}, get_wbi_mixin_key(cookie, self.proxy))
        data = _http_get_json(f'{BILIBILI_DANMU_INFO_API}?{query}', cookie, self.proxy)
        if data.get('code') != 0:
            raise RuntimeError(f'getDanmuInfo 返回 code={data.get("code")} {data.get("message", "")}')
        d = data.get('data') or {}
        hosts = d.get('host_list') or []
        if not d.get('token') or not hosts:
            raise RuntimeError('getDanmuInfo 未返回 token / host_list')
        return {'token': d['token'], 'host': hosts[0].get('host'), 'wss_port': hosts[0].get('wss_port') or 2245}

    @staticmethod
    def _pack(op: int, body: bytes) -> bytes:
        header = struct.pack('>IHHII', 16 + len(body), 16, 1, op, 1)
        return header + body

    def _session_loop(self) -> None:
        info = self._get_danmu_info()
        buvid = get_buvid3(self.platform_cookie, self.proxy)
        auth = {
            'uid': 0, 'roomid': int(self.room_id), 'protover': 3 if brotli else 2,
            'buvid': buvid, 'platform': 'web', 'type': 2, 'key': info['token'],
        }
        kwargs = self._ws_kwargs()
        kwargs['header'].append('Origin: https://live.bilibili.com')
        ws = websocket.create_connection(f"wss://{info['host']}:{info['wss_port']}/sub", **kwargs)
        self._ws = ws
        self._backoff = 1
        ws.send_binary(self._pack(7, json.dumps(auth).encode('utf-8')))
        ws.settimeout(1.0)
        logger.info(f'{self.anchor_name} B站弹幕已连接 {info["host"]}:{info["wss_port"]}')
        last_heartbeat = time.time()
        buf = b''
        while not self._stop_event.is_set():
            try:
                data = ws.recv()
            except websocket.WebSocketTimeoutException:
                data = None
            now = time.time()
            if now - last_heartbeat >= 30:
                ws.send_binary(self._pack(2, b'[object Object]'))
                last_heartbeat = now
            if data is None:
                continue
            if isinstance(data, str):
                data = data.encode('utf-8')
            buf += data
            buf = self._consume(buf, depth=0)
        try:
            ws.close()
        except Exception:
            pass

    def _consume(self, buf: bytes, depth: int = 0) -> bytes:
        """解析缓冲区里的完整数据包，返回剩余不完整部分。"""
        while len(buf) >= 16:
            packet_len, header_len, ver, op, _seq = struct.unpack('>IHHII', buf[:16])
            if len(buf) < packet_len:
                break
            body = buf[header_len:packet_len]
            buf = buf[packet_len:]
            if op == 5:
                if ver == 2:
                    try:
                        body = zlib.decompress(body)
                    except Exception:
                        continue
                    self._consume(body, depth + 1)
                elif ver == 3:
                    if brotli is None:
                        logger.debug('B站弹幕为 brotli 压缩，请执行 pip install brotli')
                        continue
                    self._consume(brotli.decompress(body), depth + 1)
                elif ver in (0, 1):
                    self._handle_message(body)
            elif op == 3:
                continue  # 心跳回复（人气值），不记录
        return buf

    def _handle_message(self, body: bytes) -> None:
        try:
            obj = json.loads(body.decode('utf-8', errors='ignore'))
        except Exception:
            return
        cmd = str(obj.get('cmd') or '').split(':')[0]
        data = obj.get('data') or {}
        try:
            if cmd == 'DANMU_MSG':
                info = obj.get('info') or []
                user = (info[2] or ['', ''])[1] if len(info) > 2 else ''
                uid = (info[2] or ['', ''])[0] if len(info) > 2 else ''
                ts = info[0][4] if info and len(info[0]) > 4 else None
                self._append(self._make_record('chat', user, uid, info[1] if len(info) > 1 else '', ts))
            elif cmd == 'SEND_GIFT':
                num = int(data.get('num') or 1)
                gold = float(data.get('price') or 0) * num if data.get('coin_type') == 'gold' else 0.0
                self._append(self._make_record('gift', data.get('uname', ''), data.get('uid', ''),
                                               f"送出 {data.get('giftName', '礼物')} x{num}", data.get('timestamp'),
                                               {'gift_name': data.get('giftName', ''), 'gift_count': num, 'diamond': gold}))
            elif cmd in ('INTERACT_WORD', 'INTERACT_WORD_V2'):
                # V2 把用户名/uid 放在 uinfo.base 下，V1 直接放在 data 下
                base = (data.get('uinfo') or {}).get('base') or {}
                uname = data.get('uname') or base.get('name', '')
                uid = data.get('uid') or base.get('mid', '')
                if data.get('msg_type') == 2:
                    self._append(self._make_record('social', uname, uid, '关注了主播', data.get('timestamp')))
                else:
                    self._append(self._make_record('member', uname, uid, '进入直播间', data.get('timestamp')))
            elif cmd == 'LIKE_INFO_V3_CLICK':
                self._append(self._make_record('like', data.get('uname', ''), data.get('uid', ''), '点赞 x1',
                                               data.get('start_time')))
            elif cmd == 'SUPER_CHAT_MESSAGE':
                user = (data.get('user_info') or {}).get('uname', '')
                self._append(self._make_record('super_chat', user, data.get('uid', ''), data.get('message', ''),
                                               data.get('start_time'),
                                               {'price': data.get('price', 0), 'duration': data.get('time', 0)}))
            elif cmd in ('GUARD_BUY', 'USER_TOAST_MSG'):
                self._append(self._make_record('guard', data.get('uname', ''), data.get('uid', ''),
                                               f"开通了 {data.get('gift_name', '舰长')} x{data.get('num', 1)}",
                                               data.get('start_time' if cmd == 'USER_TOAST_MSG' else 'timestamp'),
                                               {'gift_name': data.get('gift_name', ''), 'gift_count': data.get('num', 1)}))
            elif cmd == 'WATCHED_COUNTS':
                self._append(self._make_record('stats', '', '', f"人气 {data.get('text_large') or data.get('number', '')}",
                                               extra={'online': data.get('number')}))
            elif cmd == 'ROOM_REAL_TIME_MESSAGE':
                self._append(self._make_record('stats', '', '', f"粉丝 {data.get('fans', '')}", extra={'fans': data.get('fans')}))
            elif cmd in ('LIVE', 'PREPARING', 'CUT_OFF', 'ROOM_CHANGE', 'STOP_LIVE_ROOM'):
                self._append(self._make_record('control', '', '', f'直播间状态变化 {cmd}', extra={'cmd': cmd}))
        except Exception as e:
            logger.debug(f'B站弹幕 {cmd} 解析失败: {e}')


class DouyuDanmakuRecorder(LiveDanmakuRecorder):

    platform = '斗鱼'

    @staticmethod
    def _pack(body: bytes, msg_type: int = 689) -> bytes:
        # 长度字段 = 整包长度 - 4（即 正文 + 9），与斗鱼网页客户端一致；写成整包长度会导致服务器一直等剩余字节、不推送弹幕
        header = struct.pack('<iihbb', 9 + len(body), 9 + len(body), msg_type, 0, 0)
        return header + body + b'\0'

    @staticmethod
    def _stt(msg_type: str, **fields) -> bytes:
        parts = [f'type@={msg_type}'] + [f'{k}@={v}' for k, v in fields.items()]
        return DouyuDanmakuRecorder._pack(('/'.join(parts) + '/').encode('utf-8'))

    def _session_loop(self) -> None:
        url = random.choice(DOUYU_DANMU_HOSTS)
        kwargs = self._ws_kwargs()
        kwargs['header'].append('Origin: https://www.douyu.com')
        # 斗鱼弹幕服务器的 TLS 配置较旧，OpenSSL 3 默认安全级别下握手失败（SSLV3_ALERT_HANDSHAKE_FAILURE），只对它放宽密码套件限制
        kwargs['sslopt'] = {'ciphers': 'DEFAULT@SECLEVEL=1'}
        ws = websocket.create_connection(url, **kwargs)
        self._ws = ws
        self._backoff = 1
        ws.send_binary(self._stt('loginreq', roomid=self.room_id))
        ws.send_binary(self._stt('joingroup', rid=self.room_id, gid='-9999'))
        ws.settimeout(1.0)
        logger.info(f'{self.anchor_name} 斗鱼弹幕已连接 {url}')
        last_heartbeat = time.time()
        buf = b''
        while not self._stop_event.is_set():
            try:
                data = ws.recv()
            except websocket.WebSocketTimeoutException:
                data = None
            now = time.time()
            if now - last_heartbeat >= 45:
                ws.send_binary(self._stt('mrkl'))
                last_heartbeat = now
            if data is None:
                continue
            if isinstance(data, str):
                data = data.encode('utf-8')
            buf += data
            buf = self._consume(buf)
        try:
            ws.close()
        except Exception:
            pass

    def _consume(self, buf: bytes) -> bytes:
        while len(buf) >= 4:
            packet_len = struct.unpack('<i', buf[:4])[0]
            if packet_len <= 0:
                buf = buf[4:]
                continue
            # 长度字段 = 整包长度 - 4，所以一个包实际占 packet_len + 4 字节
            total = packet_len + 4
            if len(buf) < total:
                break
            packet = buf[:total]
            buf = buf[total:]
            body = packet[12:packet_len - 1].decode('utf-8', errors='ignore')
            for item in parse_douyu_stt(body):
                self._handle_message(item)
        return buf

    def _handle_message(self, item: dict) -> None:
        msg_type = item.get('type', '')
        user, uid = item.get('nn', ''), item.get('uid', '')
        try:
            if msg_type in ('chatmsg', 'cmt'):
                self._append(self._make_record('chat', user, uid, item.get('txt', '')))
            elif msg_type == 'ssd':  # 超级弹幕
                self._append(self._make_record('super_chat', user, uid, item.get('txt', ''),
                                               extra={'price': item.get('sp', 0), 'duration': item.get('ts', 0)}))
            elif msg_type == 'dgb':
                gift_id = str(item.get('gfid', ''))
                gift_name = next((item[k] for k in ('gfn', 'gfnm', 'giftName', 'gname') if item.get(k)), '')
                if not gift_name:
                    gift_name = _load_douyu_gift_names(self.room_id).get(gift_id, f'礼物#{gift_id or "?"}')
                count = int(item.get('gfcnt') or item.get('hits') or 1)
                self._append(self._make_record('gift', user, uid, f'送出 {gift_name} x{count}',
                                               extra={'gift_name': gift_name, 'gift_count': count, 'gift_id': gift_id}))
            elif msg_type == 'uenter':
                self._append(self._make_record('member', user, uid, '进入直播间'))
            elif msg_type == 'blab':
                self._append(self._make_record('fans_club', user, uid, '加入了粉丝团'))
            elif msg_type == 'rss':
                self._append(self._make_record('control', '', '', f"直播间状态变化 ss={item.get('ss', '')}",
                                               extra={'ss': item.get('ss', '')}))
        except Exception as e:
            logger.debug(f'斗鱼弹幕 {msg_type} 解析失败: {e}')


PLATFORM_RECORDERS = {'B站': BilibiliDanmakuRecorder, '斗鱼': DouyuDanmakuRecorder}

_sessions: dict = {}
_sessions_lock = threading.Lock()


def start_live_danmaku(platform: str, room_id: str, save_file_path: str, anchor_name: str = '',
                       cookie: Optional[str] = None, formats=('json',), proxy: Optional[str] = None,
                       sync_start: Optional[datetime] = None, subtitle_max_lines: int = 4,
                       subtitle_duration: float = 5.0, subtitle_mode: str = 'scroll',
                       playres: tuple = (1920, 1080), subtitle_types: tuple | list | None = None,
                       gift_min_diamond: float = 0.0, subtitle_font_size: int = 40) -> bool:
    recorder_cls = next((cls for name, cls in PLATFORM_RECORDERS.items() if name in platform), None)
    if recorder_cls is None:
        return False
    room_id = str(room_id or '').strip()
    if not room_id:
        logger.warning(f'没有取到直播间 room_id，本场不抓取弹幕: {anchor_name}')
        return False
    key = os.path.abspath(clean_base_path(save_file_path))
    with _sessions_lock:
        if key in _sessions:
            return False
        recorder = recorder_cls(room_id, save_file_path, anchor_name, cookie, formats, proxy, sync_start,
                                subtitle_max_lines, subtitle_duration, subtitle_mode, playres,
                                subtitle_types, gift_min_diamond, subtitle_font_size)
        ok = recorder.start()
        if ok:
            _sessions[key] = recorder
        return ok


def stop_live_danmaku(save_file_path: str) -> None:
    key = os.path.abspath(clean_base_path(save_file_path))
    with _sessions_lock:
        recorder = _sessions.pop(key, None)
    if recorder:
        recorder.stop()


def stop_all_live_danmaku() -> None:
    with _sessions_lock:
        recorders = list(_sessions.values())
        _sessions.clear()
    for recorder in recorders:
        try:
            recorder.stop()
        except Exception:
            pass

"""みゅーちゃん Discord Bot (Render 常駐版)

- Discord Gateway に常駐して、参加サーバーの全テキストチャンネルの
  メッセージをメモリに集める。
- 小さな HTTP サーバーを内蔵し、Muse からの中継リクエストを受ける。
    GET  /health        : 生存確認 (認証なし、GAS の wake 用)
    GET  /messages      : 集めたメッセージを返す (要 X-Relay-Key)
                          ?clear=1 で返した分を消す
    POST /send          : {"channel_id": "...", "content": "..."} を投稿
                          (要 X-Relay-Key)
    GET  /channels      : テキスト/ボイスチャンネル一覧 (要 X-Relay-Key)
    POST /voice/join    : {"channel_id": "..."} ボイチャに参加 (要 X-Relay-Key)
    POST /voice/say     : {"text": "..."} 読み上げ (要 X-Relay-Key)
    POST /voice/leave   : ボイチャから退出 (要 X-Relay-Key)
    POST /voice/countdown:
        {"channel_id": "...", "target_epoch": 1798729200}
        target_epoch ちょうどに「あけましておめでとうございます！」が
        始まるよう、10秒前から「10、9、…、1」を1秒間隔で読み上げる
        (要 X-Relay-Key)
- 環境変数: DISCORD_BOT_TOKEN, RELAY_KEY, PORT (Render が自動設定)
"""

import asyncio
import os
import shutil
import socket
import struct
import subprocess
import tempfile
import time
from collections import OrderedDict

import discord
import edge_tts
from aiohttp import web

TOKEN = os.environ["DISCORD_BOT_TOKEN"]
RELAY_KEY = os.environ.get("RELAY_KEY", "")
PORT = int(os.environ.get("PORT", "10000"))
TTS_VOICE = os.environ.get("TTS_VOICE", "ja-JP-NanamiNeural")

MAX_MESSAGES = 5000
CATCHUP_LIMIT = 50

intents = discord.Intents.default()
intents.guilds = True
intents.messages = True
intents.message_content = True
intents.voice_states = True

client = discord.Client(intents=intents)

# message_id -> dict (挿入順 = おおよそ時系列)
messages_by_id: "OrderedDict[str, dict]" = OrderedDict()
catchup_done = False

# ボイス再生の直列化用ロックと、カウントダウンのバックグラウンドタスク
voice_lock = asyncio.Lock()
countdown_task: "asyncio.Task | None" = None


def ffmpeg_executable() -> str:
    """ffmpeg のパス。Render の python runtime に無い場合に備え
    imageio-ffmpeg 同梱バイナリへフォールバックする。"""
    found = shutil.which("ffmpeg")
    if found:
        return found
    import imageio_ffmpeg

    return imageio_ffmpeg.get_ffmpeg_exe()


def store_message(message: discord.Message) -> None:
    if message.id in messages_by_id:
        return
    messages_by_id[str(message.id)] = {
        "id": str(message.id),
        "guild": message.guild.name if message.guild else "(DM)",
        "channel": message.channel.name if hasattr(message.channel, "name") else "(unknown)",
        "channel_id": str(message.channel.id),
        "author": str(message.author),
        "is_bot": message.author.bot,
        "content": message.content or "",
        "timestamp": message.created_at.isoformat(),
    }
    while len(messages_by_id) > MAX_MESSAGES:
        messages_by_id.popitem(last=False)


async def catchup() -> None:
    """起動時に各チャンネルの直近メッセージを取り込む (再接続時は再実行しない)。"""
    global catchup_done
    if catchup_done:
        return
    catchup_done = True
    for guild in client.guilds:
        for channel in guild.text_channels:
            try:
                async for msg in channel.history(limit=CATCHUP_LIMIT):
                    store_message(msg)
            except (discord.Forbidden, discord.HTTPException):
                continue


@client.event
async def on_ready():
    print(f"Logged in as {client.user}", flush=True)
    await catchup()


@client.event
async def on_message(message: discord.Message):
    store_message(message)


def authorized(request: web.Request) -> bool:
    return bool(RELAY_KEY) and request.headers.get("X-Relay-Key") == RELAY_KEY


def unauthorized() -> web.Response:
    return web.json_response({"ok": False, "error": "unauthorized"}, status=403)


async def health(request: web.Request) -> web.Response:
    vc = client.voice_clients[0] if client.voice_clients else None
    return web.json_response(
        {
            "ok": True,
            "bot": str(client.user) if client.user else None,
            "voice_channel": str(vc.channel.id) if vc and vc.channel else None,
            "voice_connected": bool(vc and vc.is_connected()),
        }
    )


async def get_messages(request: web.Request) -> web.Response:
    if not authorized(request):
        return unauthorized()
    items = list(messages_by_id.values())
    if request.query.get("clear") == "1":
        messages_by_id.clear()
    return web.json_response({"ok": True, "count": len(items), "messages": items})


async def send_message(request: web.Request) -> web.Response:
    if not authorized(request):
        return unauthorized()
    try:
        data = await request.json()
        channel_id = int(data["channel_id"])
        content = str(data["content"])[:2000]
    except Exception:
        return web.json_response({"ok": False, "error": "bad request"}, status=400)
    channel = client.get_channel(channel_id)
    if channel is None:
        try:
            channel = await client.fetch_channel(channel_id)
        except Exception as exc:
            return web.json_response({"ok": False, "error": f"channel not found: {exc}"}, status=404)
    try:
        sent = await channel.send(content)
    except Exception as exc:
        return web.json_response({"ok": False, "error": f"send failed: {exc}"}, status=502)
    return web.json_response({"ok": True, "message_id": str(sent.id)})


async def list_channels(request: web.Request) -> web.Response:
    if not authorized(request):
        return unauthorized()
    guilds = []
    for guild in client.guilds:
        channels = []
        for channel in guild.channels:
            if isinstance(channel, (discord.TextChannel, discord.VoiceChannel, discord.StageChannel)):
                entry = {
                    "id": str(channel.id),
                    "name": channel.name,
                    "type": str(channel.type),
                    "position": channel.position,
                }
                if isinstance(channel, (discord.VoiceChannel, discord.StageChannel)):
                    entry["members"] = [str(m) for m in channel.members]
                channels.append(entry)
        channels.sort(key=lambda c: c["position"])
        guilds.append({"id": str(guild.id), "name": guild.name, "channels": channels})
    return web.json_response({"ok": True, "guilds": guilds})


async def resolve_voice_channel(channel_id: int):
    channel = client.get_channel(channel_id)
    if channel is None:
        channel = await client.fetch_channel(channel_id)
    if not isinstance(channel, (discord.VoiceChannel, discord.StageChannel)):
        raise ValueError(f"not a voice channel: {channel!r}")
    return channel


async def join_voice(channel_id: int) -> discord.VoiceClient:
    channel = await resolve_voice_channel(channel_id)
    vc = discord.utils.get(client.voice_clients, guild=channel.guild)
    if vc is not None and vc.is_connected():
        if vc.channel.id != channel.id:
            await vc.move_to(channel)
    else:
        vc = await channel.connect(timeout=30.0, reconnect=True, self_deaf=True)
    # DAVE (音声E2EE) セッションが ready になる前に再生すると
    # 未暗号化フレームとして捨てられ無音になるため、最大5秒待つ
    for _ in range(50):
        session = getattr(getattr(vc, "_connection", None), "dave_session", None)
        if session is None or getattr(session, "ready", False):
            break
        await asyncio.sleep(0.1)
    return vc


async def voice_join(request: web.Request) -> web.Response:
    if not authorized(request):
        return unauthorized()
    try:
        data = await request.json()
        channel_id = int(data["channel_id"])
    except Exception:
        return web.json_response({"ok": False, "error": "bad request"}, status=400)
    try:
        vc = await join_voice(channel_id)
    except Exception as exc:
        return web.json_response({"ok": False, "error": f"join failed: {exc}"}, status=502)
    return web.json_response(
        {"ok": True, "channel_id": str(vc.channel.id), "channel": vc.channel.name}
    )


async def synthesize(text: str, rate: str = "+0%") -> str:
    """edge-tts で mp3 を生成して一時ファイルのパスを返す。"""
    fd, path = tempfile.mkstemp(suffix=".mp3", prefix="tts-")
    os.close(fd)
    communicate = edge_tts.Communicate(text, TTS_VOICE, rate=rate)
    await communicate.save(path)
    if os.path.getsize(path) == 0:
        raise RuntimeError("TTS produced empty audio")
    return path


async def play_file(vc: discord.VoiceClient, path: str, wait: bool = True) -> None:
    # FFmpegOpusAudio は ffmpeg 側で opus エンコードするため、
    # システムの libopus が無い環境 (Render 等) でも再生できる
    # codec=None が libopus エンコード (codec="libopus" は copy 扱いになる罠)
    source = discord.FFmpegOpusAudio(path, executable=ffmpeg_executable())
    if vc.is_playing():
        vc.stop()
        await asyncio.sleep(0.1)
    done = asyncio.Event()
    loop = asyncio.get_running_loop()

    def after(error):
        if error:
            print(f"voice playback error: {error}", flush=True)
        loop.call_soon_threadsafe(done.set)

    vc.play(source, after=after)
    if wait:
        await asyncio.wait_for(done.wait(), timeout=120)


async def voice_say(request: web.Request) -> web.Response:
    if not authorized(request):
        return unauthorized()
    try:
        data = await request.json()
        text = str(data["text"]).strip()[:500]
        if not text:
            raise ValueError("empty text")
    except Exception:
        return web.json_response({"ok": False, "error": "bad request"}, status=400)
    if not client.voice_clients:
        return web.json_response({"ok": False, "error": "not in a voice channel"}, status=409)
    vc = client.voice_clients[0]
    async with voice_lock:
        path = None
        try:
            path = await synthesize(text)
            await play_file(vc, path, wait=True)
        except Exception as exc:
            return web.json_response({"ok": False, "error": f"say failed: {exc}"}, status=502)
        finally:
            if path and os.path.exists(path):
                os.unlink(path)
    return web.json_response({"ok": True, "text": text})


def _udp_probe(host: str, port: int, payload: bytes, timeout: float = 3.0) -> dict:
    """UDP パケットを送って応答が返るか確認する (ボイス経路の切り分け用)。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(timeout)
    try:
        ip = socket.gethostbyname(host)
        sock.sendto(payload, (ip, port))
        data, addr = sock.recvfrom(2048)
        return {"ok": True, "ip": ip, "port": port, "reply_bytes": len(data), "from": str(addr)}
    except Exception as exc:
        return {"ok": False, "host": host, "port": port, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        sock.close()


async def voice_debug(request: web.Request) -> web.Response:
    """ボイスが聞こえない問題の切り分け用診断 (要 X-Relay-Key)。"""
    if not authorized(request):
        return unauthorized()
    info: dict = {}
    info["discord_py_version"] = discord.__version__
    try:
        import davey

        info["davey_version"] = getattr(davey, "__version__", "unknown")
    except Exception as exc:
        info["davey_version"] = f"not installed: {exc}"
    # ffmpeg と libopus エンコーダの有無
    exe = ffmpeg_executable()
    info["ffmpeg"] = exe
    try:
        out = subprocess.run(
            [exe, "-hide_banner", "-encoders"], capture_output=True, text=True, timeout=15
        ).stdout
        info["ffmpeg_libopus_encoder"] = "libopus" in out
    except Exception as exc:
        info["ffmpeg_libopus_encoder"] = f"error: {exc}"
    try:
        info["discord_opus_loaded"] = discord.opus.is_loaded()
    except Exception as exc:
        info["discord_opus_loaded"] = f"error: {exc}"
    # TTS 生成確認
    try:
        path = await synthesize("テストです。")
        info["tts_bytes"] = os.path.getsize(path)
        os.unlink(path)
    except Exception as exc:
        info["tts_error"] = str(exc)
    # 一般的な UDP 疎通 (DNS クエリを 1.1.1.1:53 へ)
    dns_query = struct.pack(">HHHHHH", 0x1234, 0x0100, 1, 0, 0, 0) + b"\x07example\x03com\x00" + struct.pack(">HH", 1, 1)
    info["udp_dns_1_1_1_1"] = await asyncio.to_thread(_udp_probe, "1.1.1.1", 53, dns_query)
    # ボイス接続状態
    vc = client.voice_clients[0] if client.voice_clients else None
    if vc is None:
        info["voice"] = None
    else:
        me = vc.guild.me
        vs = me.voice
        perms = vc.channel.permissions_for(me)
        conn = getattr(vc, "_connection", None)
        info["voice"] = {
            "channel_id": str(vc.channel.id),
            "channel": vc.channel.name,
            "connected": vc.is_connected(),
            "playing": vc.is_playing(),
            "endpoint": getattr(vc, "endpoint", None),
            "average_latency": getattr(vc, "average_latency", None),
            "server_mute": vs.mute if vs else None,
            "server_deaf": vs.deaf if vs else None,
            "self_mute": vs.self_mute if vs else None,
            "self_deaf": vs.self_deaf if vs else None,
            "suppress": vs.suppress if vs else None,
            "perm_connect": perms.connect,
            "perm_speak": perms.speak,
            "conn_ip": getattr(conn, "ip", None),
            "conn_port": getattr(conn, "port", None),
            "dave_session_ready": (
                getattr(getattr(conn, "dave_session", None), "ready", None)
                if conn is not None
                else None
            ),
            "mode": getattr(conn, "mode", None),
        }
        # Discord ボイスサーバーへの IP discovery (UDP) が返るか
        ip = getattr(conn, "ip", None)
        port = getattr(conn, "port", None)
        if ip and port:
            packet = struct.pack(">HHI", 0x1, 70, 0) + b"\x00" * 66
            info["udp_voice_discovery"] = await asyncio.to_thread(
                _udp_probe, ip, int(port), packet
            )
    return web.json_response({"ok": True, "debug": info})


async def voice_leave(request: web.Request) -> web.Response:
    if not authorized(request):
        return unauthorized()
    left = []
    for vc in list(client.voice_clients):
        left.append(str(vc.channel.id) if vc.channel else None)
        try:
            await vc.disconnect(force=True)
        except Exception as exc:
            print(f"voice disconnect error: {exc}", flush=True)
    return web.json_response({"ok": True, "left": left})


async def run_countdown(channel_id: int, target_epoch: float) -> None:
    """target_epoch の10秒前から数字を読み上げ、ちょうどに新年のあいさつ。"""
    greeting = "あけましておめでとうございます！2027年もよろしくお願いします！"
    numbers = list(range(10, 0, -1))
    paths: dict[str, str] = {}
    try:
        # 音声を事前生成 (数字は速めに読んで1秒に収める)
        for n in numbers:
            paths[str(n)] = await synthesize(f"{n}", rate="+30%")
        paths["greeting"] = await synthesize(greeting)
        vc = await join_voice(channel_id)
        print(f"countdown scheduled: target={target_epoch} channel={channel_id}", flush=True)
        schedule = [(target_epoch - n, paths[str(n)]) for n in numbers]
        schedule.append((target_epoch, paths["greeting"]))
        async with voice_lock:
            for start_at, path in schedule:
                delay = start_at - time.time()
                if delay > 0:
                    await asyncio.sleep(delay)
                elif delay < -0.9:
                    continue  # 大きく遅れた数字は飛ばす
                if not vc.is_connected():
                    vc = await join_voice(channel_id)
                await play_file(vc, path, wait=False)
            # あいさつの再生完了を待つ
            while vc.is_playing():
                await asyncio.sleep(0.2)
        print("countdown finished", flush=True)
    except asyncio.CancelledError:
        print("countdown cancelled", flush=True)
        raise
    except Exception as exc:
        print(f"countdown failed: {exc}", flush=True)
    finally:
        for path in paths.values():
            if os.path.exists(path):
                os.unlink(path)


async def voice_countdown(request: web.Request) -> web.Response:
    global countdown_task
    if not authorized(request):
        return unauthorized()
    try:
        data = await request.json()
        channel_id = int(data["channel_id"])
        target_epoch = float(data["target_epoch"])
    except Exception:
        return web.json_response({"ok": False, "error": "bad request"}, status=400)
    if target_epoch - time.time() < 3:
        return web.json_response(
            {"ok": False, "error": "target_epoch is too soon or in the past"}, status=400
        )
    if countdown_task is not None and not countdown_task.done():
        countdown_task.cancel()
    countdown_task = asyncio.create_task(run_countdown(channel_id, target_epoch))
    return web.json_response(
        {"ok": True, "scheduled": True, "channel_id": str(channel_id), "target_epoch": target_epoch}
    )


# Discord アクティビティの CSP はインライン script/style をブロックするため、
# CSS/JS は同一オリジンの別ファイルとして配信する
ACTIVITY_CSS = """  html,body{margin:0;height:100%;background:#0b1026;color:#fff;
    font-family:"Hiragino Sans","Noto Sans JP",sans-serif;overflow:hidden}
  #fw{position:fixed;inset:0}
  #wrap{position:fixed;inset:0;display:flex;flex-direction:column;
    align-items:center;justify-content:center;text-align:center;z-index:1}
  #label{font-size:clamp(18px,4vw,34px);opacity:.85;letter-spacing:.2em}
  #time{font-size:clamp(64px,16vw,180px);font-weight:800;
    font-variant-numeric:tabular-nums;line-height:1.1}
  #time.hot{color:#ffd54d;animation:pulse .5s infinite alternate}
  #msg{font-size:clamp(30px,8vw,84px);font-weight:800;color:#ffd54d;display:none}
  @keyframes pulse{from{transform:scale(1)}to{transform:scale(1.06)}}
"""

ACTIVITY_JS = """(function(){
  // 2027-01-01 00:00 JST = 2026-12-31 15:00 UTC
  var target = Date.UTC(2026, 11, 31, 15, 0, 0);
  var timeEl = document.getElementById('time');
  var msgEl = document.getElementById('msg');
  var labelEl = document.getElementById('label');
  var done = false;
  function pad(n){ return (n < 10 ? '0' : '') + n; }
  function tick(){
    var rest = target - Date.now();
    if (rest <= 0) {
      if (!done) {
        done = true;
        timeEl.style.display = 'none';
        labelEl.style.display = 'none';
        msgEl.style.display = 'block';
        startFireworks();
      }
      return;
    }
    var s = Math.floor(rest / 1000);
    var h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
    timeEl.textContent = pad(h) + ':' + pad(m) + ':' + pad(sec);
    timeEl.className = rest <= 10000 ? 'hot' : '';
    requestAnimationFrame(tick);
  }
  requestAnimationFrame(tick);

  function startFireworks(){
    var cv = document.getElementById('fw'), ctx = cv.getContext('2d');
    function resize(){ cv.width = innerWidth; cv.height = innerHeight; }
    resize(); addEventListener('resize', resize);
    var parts = [];
    var colors = ['#ff5d5d','#ffd54d','#6dff8a','#5db9ff','#ff8ae2','#b28aff'];
    function burst(){
      var cx = cv.width * (0.15 + Math.random() * 0.7);
      var cy = cv.height * (0.15 + Math.random() * 0.4);
      var color = colors[Math.floor(Math.random() * colors.length)];
      for (var i = 0; i < 80; i++) {
        var a = Math.random() * Math.PI * 2, v = 1 + Math.random() * 5;
        parts.push({x:cx, y:cy, vx:Math.cos(a)*v, vy:Math.sin(a)*v,
                    life:50 + Math.random()*40, color:color});
      }
    }
    burst();
    setInterval(burst, 700);
    (function draw(){
      ctx.fillStyle = 'rgba(11,16,38,0.18)';
      ctx.fillRect(0, 0, cv.width, cv.height);
      parts = parts.filter(function(p){ return p.life > 0; });
      for (var i = 0; i < parts.length; i++) {
        var p = parts[i];
        p.x += p.vx; p.y += p.vy; p.vy += 0.05; p.vx *= 0.99; p.life--;
        ctx.globalAlpha = Math.max(p.life / 60, 0);
        ctx.fillStyle = p.color;
        ctx.beginPath(); ctx.arc(p.x, p.y, 2.2, 0, Math.PI * 2); ctx.fill();
      }
      ctx.globalAlpha = 1;
      requestAnimationFrame(draw);
    })();
  }
})();
"""

ACTIVITY_HTML = """<!DOCTYPE html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>年越しカウントダウン</title>
<link rel="stylesheet" href="/activity.css">
</head>
<body>
<canvas id="fw"></canvas>
<div id="wrap">
  <div id="label">🎍 2027年まであと 🎍</div>
  <div id="time">--:--:--</div>
  <div id="msg">🎆 HAPPY NEW YEAR 🎆<br>あけましておめでとうございます！</div>
</div>
<script src="/activity.js"></script>
</body>
</html>
"""


async def activity(request: web.Request) -> web.Response:
    return web.Response(text=ACTIVITY_HTML, content_type="text/html", charset="utf-8")


async def activity_css(request: web.Request) -> web.Response:
    return web.Response(text=ACTIVITY_CSS, content_type="text/css", charset="utf-8")


async def activity_js(request: web.Request) -> web.Response:
    return web.Response(
        text=ACTIVITY_JS, content_type="application/javascript", charset="utf-8"
    )


async def main() -> None:
    app = web.Application()
    app.router.add_get("/health", health)
    # アクティビティの URL Mapping は Target にホスト名のみ指定し、
    # ルート "/" が読み込まれるため、ここでもページを返す
    app.router.add_get("/", activity)
    app.router.add_get("/activity", activity)
    app.router.add_get("/activity.css", activity_css)
    app.router.add_get("/activity.js", activity_js)
    app.router.add_get("/messages", get_messages)
    app.router.add_post("/send", send_message)
    app.router.add_get("/channels", list_channels)
    app.router.add_post("/voice/join", voice_join)
    app.router.add_post("/voice/say", voice_say)
    app.router.add_post("/voice/leave", voice_leave)
    app.router.add_get("/voice/debug", voice_debug)
    app.router.add_post("/voice/countdown", voice_countdown)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"HTTP server listening on {PORT}", flush=True)
    await client.start(TOKEN)


if __name__ == "__main__":
    asyncio.run(main())

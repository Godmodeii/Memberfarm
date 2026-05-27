import discord
import requests
import json
import fastapi
import uvicorn
import os
import multiprocessing
import random
import time
import asyncio
import urllib.parse
import datetime
import io

from discord.ext import commands, tasks
from multiprocessing import Process
from fastapi import Query
from fastapi.responses import HTMLResponse

# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURATION
# ══════════════════════════════════════════════════════════════════════════════

config = {}
try:
    with open('config.json', 'r') as f:
        config = json.load(f)
except:
    pass

token    = os.getenv('DISCORD_TOKEN') or config.get('token')
secret   = os.getenv('CLIENT_SECRET') or config.get('secret')
app_id   = os.getenv('CLIENT_ID') or config.get('id')
redirect = os.getenv('REDIRECT_URI') or config.get('redirect')
api      = os.getenv('API_ENDPOINT') or config.get('api_endpoint') or "https://discord.com/api/v10"
logs     = os.getenv('WEBHOOK_LOGS', '[]')
if isinstance(logs, str):
    try:
        logs = json.loads(logs)
    except:
        logs = config.get('logs', [])

BOT_NAME = "VaultBot"
PREFIX   = "!"

# ── Channel IDs ──
# CANAL_TUTORIAL    → #tutorial       (full bot guide)
# CANAL_INVITAR_BOT → #invite-bot     (bot invite link)
# CANAL_VERIFICAR   → #authenticate   (OAuth2 link for users)
# CANAL_MIEMBROS    → #add-members    (member commands)
def _to_int(val, default=0):
    try:
        return int(val) if val not in (None, '', '0') else default
    except (ValueError, TypeError):
        return default

CANAL_TUTORIAL      = _to_int(os.getenv('CANAL_GENERAL',      config.get('canal_general',      0)))
CANAL_INVITAR_BOT   = _to_int(os.getenv('CANAL_INVITAR_BOT',  config.get('canal_invitar_bot',  0)))
CANAL_VERIFICAR     = _to_int(os.getenv('CANAL_VERIFICAR',    config.get('canal_verificar',    0)))
CANAL_MIEMBROS      = _to_int(os.getenv('CANAL_MIEMBROS',     config.get('canal_miembros',     0)))

OWNER_ID = _to_int(os.getenv('OWNER_ID', config.get('owner_id', 0)))

# ── Plan roles: role_id → members per pull ──
PLAN_ROLES = {
    1508972096817205402: 5,
    1508972096817205401: 10,
    1508972096817205403: 15,
    1508972096817205404: 25,
    1508972096817205405: 30,
}
DEFAULT_PULL_LIMIT = 2

PLAN_LABELS = {
    1508972096817205402: "5 Members Per Pull",
    1508972096817205401: "10 Members Per Pull",
    1508972096817205403: "15 Members Per Pull",
    1508972096817205404: "25 Members Per Pull",
    1508972096817205405: "30 Members Per Pull",
}

WEBHOOKS_FILE    = 'webhooks.json'
GUILD_JOINS_FILE = 'guild_joins.json'
MAIN_SERVER_ID   = 1508972096817205399
DAYS_BEFORE_LEAVE = 14

def load_webhooks():
    if os.path.exists(WEBHOOKS_FILE):
        with open(WEBHOOKS_FILE, 'r') as f:
            return json.load(f)
    return {}

def save_webhooks(data):
    with open(WEBHOOKS_FILE, 'w') as f:
        json.dump(data, f, indent=2)

def load_guild_joins():
    if os.path.exists(GUILD_JOINS_FILE):
        with open(GUILD_JOINS_FILE, 'r') as f:
            return json.load(f)
    return {}

def save_guild_joins(data):
    with open(GUILD_JOINS_FILE, 'w') as f:
        json.dump(data, f, indent=2)

guild_webhooks: dict = load_webhooks()
guild_join_times: dict = load_guild_joins()

# ══════════════════════════════════════════════════════════════════════════════
#  FASTAPI + BOT
# ══════════════════════════════════════════════════════════════════════════════
app     = fastapi.FastAPI()
intents = discord.Intents.all()
bot     = commands.Bot(command_prefix=PREFIX, intents=intents)
bot.remove_command('help')

# ══════════════════════════════════════════════════════════════════════════════
#  EVENTS
# ══════════════════════════════════════════════════════════════════════════════
@tasks.loop(hours=1)
async def auto_leave_check():
    """Leave servers that have been joined for more than DAYS_BEFORE_LEAVE days."""
    now = time.time()
    cutoff = DAYS_BEFORE_LEAVE * 86400
    for guild in list(bot.guilds):
        if guild.id == MAIN_SERVER_ID:
            continue
        gid = str(guild.id)
        joined_at = guild_join_times.get(gid)
        if joined_at and (now - joined_at) >= cutoff:
            print(f"[{BOT_NAME}] Auto-leaving server: {guild.name} ({guild.id}) — {DAYS_BEFORE_LEAVE} days elapsed")
            embed = discord.Embed(
                title="👋 Auto-left a server",
                description=(
                    f"**Server:** {guild.name}\n"
                    f"**ID:** `{guild.id}`\n"
                    f"**Reason:** {DAYS_BEFORE_LEAVE}-day limit reached"
                ),
                color=discord.Color.orange(),
                timestamp=datetime.datetime.now()
            )
            embed.set_footer(text=embed_footer())
            await send_log(embed)
            await guild.leave()
            guild_join_times.pop(gid, None)
            save_guild_joins(guild_join_times)


@bot.event
async def on_ready():
    os.system('cls || clear')
    await bot.change_presence(
        activity=discord.Activity(
            type=discord.ActivityType.watching,
            name=f"{PREFIX}help | {BOT_NAME}"
        )
    )
    print(f"[{BOT_NAME}] Connected as: {bot.user}")
    print(f"[{BOT_NAME}] Prefix: {PREFIX}")
    print(f"[{BOT_NAME}] Servers: {len(bot.guilds)}")

    # Seed join times for any guild not yet tracked
    for guild in bot.guilds:
        gid = str(guild.id)
        if gid not in guild_join_times:
            guild_join_times[gid] = time.time()
    save_guild_joins(guild_join_times)

    # Start the auto-leave background task
    if not auto_leave_check.is_running():
        auto_leave_check.start()

    # ── #tutorial: full bot guide ──
    if CANAL_TUTORIAL:
        channel = bot.get_channel(CANAL_TUTORIAL)
        if channel:
            async for msg in channel.history(limit=20):
                if msg.author == bot.user:
                    await msg.delete()
            await send_tutorial_message(channel)

    # ── #invite-bot: bot invite link ──
    if CANAL_INVITAR_BOT:
        channel = bot.get_channel(CANAL_INVITAR_BOT)
        if channel:
            async for msg in channel.history(limit=20):
                if msg.author == bot.user:
                    await msg.delete()
            await send_invite_bot_message(channel)

    # ── #authenticate: OAuth2 link for users ──
    if CANAL_VERIFICAR:
        channel = bot.get_channel(CANAL_VERIFICAR)
        if channel:
            async for msg in channel.history(limit=20):
                if msg.author == bot.user:
                    await msg.delete()
            await send_authenticate_message(channel)

    # ── #add-members: command overview ──
    if CANAL_MIEMBROS:
        channel = bot.get_channel(CANAL_MIEMBROS)
        if channel:
            async for msg in channel.history(limit=20):
                if msg.author == bot.user:
                    await msg.delete()
            await send_members_message(channel)


@bot.event
async def on_guild_join(guild):
    print(f"[{BOT_NAME}] Joined new server: {guild.name} ({guild.id})")
    # Record join time for auto-leave tracking
    gid = str(guild.id)
    if gid not in guild_join_times:
        guild_join_times[gid] = time.time()
        save_guild_joins(guild_join_times)
    embed = discord.Embed(
        title="🆕 Bot added to a server",
        description=(
            f"**Server:** {guild.name}\n"
            f"**ID:** `{guild.id}`\n"
            f"**Members:** `{guild.member_count}`\n"
            f"**Auto-leave in:** {DAYS_BEFORE_LEAVE} days"
        ),
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed.set_footer(text=embed_footer())
    await send_log(embed)


@bot.event
async def on_message(message):
    if message.author.bot:
        return

    ctx = await bot.get_context(message)

    if ctx.valid and ctx.command:
        cmd_name = ctx.command.name

        cmds_owner    = {'transfer', 'refresh', 'count', 'status', 'assignrole'}
        cmds_members  = {'members'}
        cmds_verify   = {'link'}

        # Owner and member commands → only in #add-members
        if cmd_name in cmds_owner or cmd_name in cmds_members:
            if CANAL_MIEMBROS and message.channel.id != CANAL_MIEMBROS:
                await message.channel.send(
                    embed=embed_error(f"❌ That command can only be used in <#{CANAL_MIEMBROS}>."),
                    delete_after=5
                )
                await message.delete()
                return

        # !link → only in #authenticate
        if cmd_name in cmds_verify:
            if CANAL_VERIFICAR and message.channel.id != CANAL_VERIFICAR:
                await message.channel.send(
                    embed=embed_error(f"❌ That command can only be used in <#{CANAL_VERIFICAR}>."),
                    delete_after=5
                )
                await message.delete()
                return

    await bot.process_commands(message)


# ══════════════════════════════════════════════════════════════════════════════
#  FASTAPI
# ══════════════════════════════════════════════════════════════════════════════
def start_fastapi():
    uvicorn.run("bot:app", host='0.0.0.0', port=5000, reload=False)

def keep_alive():
    Process(target=start_fastapi).start()

@app.get("/")
async def index():
    return {"status": "active", "bot": BOT_NAME}

@app.get('/callback')
def authenticate(code=Query(...)):
    try:
        data = {
            'client_id':     app_id,
            'client_secret': secret,
            'grant_type':    'authorization_code',
            'code':          code,
            'redirect_uri':  redirect,
            'scope':         'identify guilds.join'
        }
        response = requests.post(f'{api}/oauth2/token', data=data)
        response.raise_for_status()
        details = response.json()

        access_token  = details['access_token']
        refresh_token = details['refresh_token']

        headers   = {'Authorization': f'Bearer {access_token}'}
        user_info = requests.get(f'{api}/users/@me', headers=headers).json()
        user_id   = user_info['id']
        username  = user_info.get('username', 'unknown')

        lines = []
        if os.path.exists('auths.txt'):
            with open('auths.txt', 'r') as f:
                lines = f.readlines()

        found = False
        for i, line in enumerate(lines):
            if line.startswith(f"{user_id},"):
                lines[i] = f'{user_id},{access_token},{refresh_token}\n'
                found = True
                break
        if not found:
            lines.append(f'{user_id},{access_token},{refresh_token}\n')

        with open('auths.txt', 'w') as f:
            f.writelines(lines)

        embed_log = discord.Embed(
            title="✅ New authentication",
            description=f"**{username}** authenticated successfully.",
            color=discord.Color.green(),
            timestamp=datetime.datetime.now()
        )
        embed_log.add_field(name="👤 User",          value=f"`{username}`",             inline=True)
        embed_log.add_field(name="🆔 ID",            value=f"`{user_id}`",              inline=True)
        embed_log.add_field(name="🔑 Partial token", value=f"`{access_token[:20]}...`", inline=False)
        embed_log.set_footer(text=embed_footer())
        send_log_sync(embed_log)

        html = generate_html_response(
            title="✅ Authentication successful!",
            message=f"Welcome, <strong>{username}</strong>.",
            subtext="You can close this tab now.",
            title_color="#57f287"
        )
        return HTMLResponse(content=html)

    except Exception as e:
        print(f"[Authentication error] {e}")
        embed_err = discord.Embed(
            title="❌ Authentication error",
            description=f"Error: `{str(e)}`",
            color=discord.Color.red(),
            timestamp=datetime.datetime.now()
        )
        embed_err.set_footer(text=embed_footer())
        send_log_sync(embed_err)

        html = generate_html_response(
            title="❌ Authentication error",
            message=f"Error: {str(e)}",
            subtext="Please try again later.",
            title_color="#ed4245"
        )
        return HTMLResponse(content=html, status_code=500)


# ══════════════════════════════════════════════════════════════════════════════
#  UTILITIES
# ══════════════════════════════════════════════════════════════════════════════
def embed_footer():
    return f"{BOT_NAME} • Authentication System"

def embed_error(description: str) -> discord.Embed:
    return discord.Embed(description=description, color=discord.Color.red())

def embed_ok(title: str, description: str) -> discord.Embed:
    return discord.Embed(title=title, description=description, color=discord.Color.green(),
                         timestamp=datetime.datetime.now())

def progress_bar(current, total, length=20):
    filled = int(length * current // total) if total > 0 else 0
    bar = '█' * filled + '─' * (length - filled)
    return f"`[{bar}]` {current}/{total}"

def add_member(guild_id, user_id, access_token):
    url     = f"{api}/guilds/{guild_id}/members/{user_id}"
    data    = {"access_token": access_token}
    headers = {
        "Authorization": f"Bot {token}",
        "Content-Type":  "application/json"
    }
    try:
        r = requests.put(url, headers=headers, json=data)
        return r.status_code in (201, 204)
    except Exception as e:
        print(f"[Error adding member] {e}")
        return False

async def get_username(access_token):
    headers = {'Authorization': f'Bearer {access_token}'}
    try:
        r = requests.get(f'{api}/users/@me', headers=headers)
        if r.status_code == 200:
            u = r.json()
            return u.get('global_name') or u.get('username', 'unknown')
        return "unknown"
    except:
        return "unknown"

def count_auths():
    if not os.path.exists('auths.txt'):
        return 0
    users = set()
    with open('auths.txt', 'r') as f:
        for line in f:
            try:
                uid, _, _ = line.strip().split(',')
                users.add(uid)
            except:
                continue
    return len(users)

def get_plan_limit(member: discord.Member) -> tuple[int, str]:
    """Return (limit, label) for the highest plan role the member has."""
    member_role_ids = {r.id for r in member.roles}
    best_limit = DEFAULT_PULL_LIMIT
    best_label = "Default (2 Members Per Pull)"
    for role_id, limit in PLAN_ROLES.items():
        if role_id in member_role_ids and limit > best_limit:
            best_limit = limit
            best_label = PLAN_LABELS[role_id]
    return best_limit, best_label

def is_authenticated(user_id: int) -> bool:
    """Check if a user (by Discord ID) is in auths.txt."""
    if not os.path.exists('auths.txt'):
        return False
    sid = str(user_id)
    with open('auths.txt', 'r') as f:
        for line in f:
            try:
                uid, _, _ = line.strip().split(',')
                if uid == sid:
                    return True
            except:
                continue
    return False

def send_log_sync(embed: discord.Embed):
    """
    Send embed to log 1 (primary).
    Falls back to log 2 (backup) if log 1 fails.
    """
    if not logs:
        return
    try:
        r = requests.post(logs[0], json={'embeds': [embed.to_dict()]}, timeout=5)
        if r.status_code in (200, 204):
            return
    except Exception as e:
        print(f"[Log 1 error] {e}")
    if len(logs) > 1:
        try:
            requests.post(logs[1], json={'embeds': [embed.to_dict()]}, timeout=5)
        except Exception as e:
            print(f"[Log 2 error] {e}")

async def send_log(embed: discord.Embed):
    send_log_sync(embed)

def generate_html_response(title, message, subtext, title_color):
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>{BOT_NAME}</title>
    <style>
        * {{ margin:0; padding:0; box-sizing:border-box; }}
        body {{ background:#2b2d31; color:#fff; font-family:'Segoe UI',Arial,sans-serif;
                display:flex; align-items:center; justify-content:center; min-height:100vh; }}
        .card {{ background:#313338; border-radius:16px; padding:40px 50px;
                 text-align:center; max-width:420px; box-shadow:0 8px 32px rgba(0,0,0,.4); }}
        h1 {{ color:{title_color}; font-size:1.6rem; margin-bottom:12px; }}
        p  {{ color:#b5bac1; margin:6px 0; }}
        strong {{ color:#fff; }}
        hr {{ border:none; border-top:1px solid #404249; margin:20px 0; }}
        small {{ color:#72767d; font-size:.8rem; }}
    </style>
</head>
<body>
    <div class="card">
        <h1>{title}</h1>
        <p>{message}</p>
        <p>{subtext}</p>
        <hr>
        <small>{BOT_NAME} — Authentication System</small>
    </div>
</body>
</html>"""

def generate_oauth_link():
    params = {
        'client_id':     app_id,
        'response_type': 'code',
        'redirect_uri':  redirect,
        'scope':         'identify guilds.join'
    }
    return "https://discord.com/oauth2/authorize?" + urllib.parse.urlencode(params)

def generate_invite_link():
    params = {
        'client_id':   app_id,
        'permissions': '8',
        'scope':       'bot applications.commands'
    }
    return "https://discord.com/oauth2/authorize?" + urllib.parse.urlencode(params)


# ══════════════════════════════════════════════════════════════════════════════
#  AUTO CHANNEL MESSAGES
# ══════════════════════════════════════════════════════════════════════════════

async def send_tutorial_message(channel: discord.TextChannel):
    """#tutorial — Full VaultBot usage guide."""
    link_bot  = generate_invite_link()
    link_auth = generate_oauth_link()

    embed = discord.Embed(
        title="📖 Welcome to VaultBot — Full Guide",
        description=(
            "**VaultBot** is a member backup and restoration system for Discord.\n"
            "It saves authenticated users and automatically adds them to any server.\n\u200b"
        ),
        color=discord.Color.purple(),
        timestamp=datetime.datetime.now()
    )

    embed.add_field(name="━━━ 📋 How does it work? ━━━", value="\u200b", inline=False)
    embed.add_field(
        name="**Step 1 — Invite the bot to your server**",
        value=(
            f"Use the <#{CANAL_INVITAR_BOT}> channel to get the invite link.\n"
            f"[👉 Invite VaultBot]({link_bot})\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="**Step 2 — Register your webhook**",
        value=(
            "Once the bot is in your server, type:\n"
            "`!setwebhook <your_webhook_url>`\n"
            "This links your server so it can receive members.\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="**Step 3 — Collect authentications**",
        value=(
            f"Share the <#{CANAL_VERIFICAR}> channel link with your users.\n"
            f"Every user who clicks and accepts will be saved to the database.\n"
            f"[🔗 Authentication link]({link_auth})\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="**Step 4 — Add members to your server**",
        value=(
            f"Go to <#{CANAL_MIEMBROS}> and use:\n"
            f"`!members <amount>` — for example: `!members 100`\n"
            f"The bot automatically adds authenticated users to your server.\n\u200b"
        ),
        inline=False
    )

    embed.add_field(name="━━━ 🤖 Available commands ━━━", value="\u200b", inline=False)
    embed.add_field(
        name="General commands",
        value=(
            "`!help` — Shows this guide inside Discord\n"
            "`!invite` — Link to invite the bot\n"
            "`!link` — OAuth2 link for users to authenticate\n"
            "`!status` — Real-time bot statistics\n"
            "`!setwebhook <url>` — Register your server's webhook\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="Member commands (in #add-members)",
        value=(
            "`!members <amount>` — Add authenticated users to your server\n"
            "`!count` — How many users are in the database\n"
            "`!refresh` — Renew tokens for all saved users\n"
            "`!transfer <guild_id> <amount>` — Transfer to another server by ID\n\u200b"
        ),
        inline=False
    )

    embed.add_field(
        name="━━━ ⚠️ Important ━━━",
        value=(
            "• Only **administrators** can register a webhook with `!setwebhook`.\n"
            "• **You** (the bot owner) can use `!count`, `!refresh`, and `!transfer`.\n"
            "• You must be **authenticated** to use `!members`.\n"
            "• Tokens are renewed with `!refresh` — do it every 7–14 days.\n\u200b"
        ),
        inline=False
    )

    embed.set_footer(text=embed_footer())

    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Invite VaultBot", style=discord.ButtonStyle.link, url=link_bot,  emoji="🤖"))
    view.add_item(discord.ui.Button(label="Authenticate",    style=discord.ButtonStyle.link, url=link_auth, emoji="🔗"))

    await channel.send(embed=embed, view=view)


async def send_invite_bot_message(channel: discord.TextChannel):
    """#invite-bot — Shows only the bot invite link."""
    link_bot = generate_invite_link()

    embed = discord.Embed(
        title="🤖 Invite VaultBot to your server",
        description=(
            "Click the button below to add **VaultBot** to your Discord server.\n\n"
            "Once it's in, register your webhook with:\n"
            f"`!setwebhook <your_webhook_url>`\n\n"
            f"Not sure what a webhook is? Visit <#{CANAL_TUTORIAL}> for the full guide.\n\u200b"
        ),
        color=discord.Color.blurple(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(
        name="🔗 Direct link",
        value=f"[👉 Click here to invite VaultBot]({link_bot})",
        inline=False
    )
    embed.add_field(
        name="📋 After inviting",
        value=(
            "**1.** Go to your server → Settings → Integrations → Webhooks\n"
            "**2.** Create a webhook in the channel you want\n"
            "**3.** Copy the URL and use it with `!setwebhook <url>`"
        ),
        inline=False
    )
    embed.set_footer(text=embed_footer())

    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Invite VaultBot", style=discord.ButtonStyle.link, url=link_bot, emoji="🤖"))

    await channel.send(embed=embed, view=view)


async def send_authenticate_message(channel: discord.TextChannel):
    """#authenticate — OAuth2 link for users to authenticate."""
    link_auth = generate_oauth_link()

    embed = discord.Embed(
        title="🔐 Authenticate with VaultBot",
        description=(
            "To be automatically added to servers that use **VaultBot**,\n"
            "you need to authenticate once with your Discord account.\n\n"
            "It's **completely safe** — only identification and server-join permissions are requested.\n\u200b"
        ),
        color=discord.Color.blue(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(
        name="✅ What happens when you authenticate?",
        value=(
            "• Your account is saved to the bot's database.\n"
            "• You can be added to servers that use VaultBot automatically.\n"
            "• You'll receive a confirmation in your browser.\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="🔗 Authentication link",
        value=f"[👉 **Click here to authenticate**]({link_auth})",
        inline=False
    )
    embed.add_field(
        name="⚠️ Note",
        value=(
            "If you've authenticated before, doing it again simply refreshes your token.\n"
            "You won't be double-registered."
        ),
        inline=False
    )
    embed.set_footer(text=embed_footer())

    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Authenticate now", style=discord.ButtonStyle.link, url=link_auth, emoji="🔗"))

    await channel.send(embed=embed, view=view)


async def send_members_message(channel: discord.TextChannel):
    """#add-members — Overview of all member commands."""
    embed = discord.Embed(
        title="🌾 Member Commands Channel",
        description=(
            "Use all member-related commands here.\n"
            "**You must be authenticated** to use `!members`.\n\u200b"
        ),
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )

    embed.add_field(name="━━━ 🚀 Available commands ━━━", value="\u200b", inline=False)
    embed.add_field(
        name="🌾 `!members <server_id>`",
        value=(
            "Adds authenticated users to the specified server (bot must be in it).\n"
            "Amount per pull is determined by your plan — no webhook needed.\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="🏅 Plans — Members Per Pull",
        value=(
            "🔹 No role → **2** members\n"
            f"🔹 <@&1508972096817205402> → **5** members\n"
            f"🔹 <@&1508972096817205401> → **10** members\n"
            f"🔹 <@&1508972096817205403> → **15** members\n"
            f"🔹 <@&1508972096817205404> → **25** members\n"
            f"🔹 <@&1508972096817205405> → **30** members\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="🔢 `!count`",
        value=(
            "Shows how many unique users are in the authentication database.\n"
            "*(Owner only)*\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="🔄 `!refresh`",
        value=(
            "Renews the tokens for all saved users so they don't expire.\n"
            "Use it every **7–14 days** to keep tokens active.\n"
            "*(Owner only)*\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="🔀 `!transfer <guild_id> <amount>`",
        value=(
            "Transfers users directly to any server by its ID.\n"
            "The bot must be in that server.\n"
            "**Example:** `!transfer 123456789012345678 50`\n"
            "*(Owner only)*\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="📊 `!status`",
        value=(
            "Shows bot statistics: latency, total auths, servers, and active webhooks.\n\u200b"
        ),
        inline=False
    )
    embed.add_field(
        name="━━━ ⚠️ Requirements for !members ━━━",
        value=(
            "✅ You must have a webhook registered (`!setwebhook <url>`)\n"
            "✅ You must be authenticated (go through <#{}>)\n"
            "✅ There must be users in the database\n"
            "✅ The bot must be in your server".format(CANAL_VERIFICAR)
        ),
        inline=False
    )
    embed.set_footer(text=embed_footer())

    await channel.send(embed=embed)


# ══════════════════════════════════════════════════════════════════════════════
#  PERMISSION CHECKS
# ══════════════════════════════════════════════════════════════════════════════
def is_owner():
    async def predicate(ctx):
        if ctx.author.id != OWNER_ID:
            await ctx.send(embed=embed_error("❌ You don't have permission to use this command."), delete_after=5)
            return False
        return True
    return commands.check(predicate)

def has_webhook():
    async def predicate(ctx):
        gid = str(ctx.guild.id)
        if gid not in guild_webhooks:
            await ctx.send(embed=embed_error(
                "❌ This server has no webhook registered.\n"
                f"An administrator must run `!setwebhook <url>` first."
            ), delete_after=10)
            return False
        return True
    return commands.check(predicate)

def check_authenticated():
    """Check that the command user is in auths.txt."""
    async def predicate(ctx):
        if not is_authenticated(ctx.author.id):
            channel_ref = f"<#{CANAL_VERIFICAR}>" if CANAL_VERIFICAR else "`#authenticate`"
            await ctx.send(embed=embed_error(
                f"❌ You are not authenticated.\n"
                f"Go to {channel_ref} and click the authentication link before using this command."
            ), delete_after=10)
            return False
        return True
    return commands.check(predicate)


# ══════════════════════════════════════════════════════════════════════════════
#  COMMANDS
# ══════════════════════════════════════════════════════════════════════════════

# ── !help ─────────────────────────────────────────────────────────────────────
@bot.command(name='help')
async def help_cmd(ctx):
    link_bot  = generate_invite_link()
    link_auth = generate_oauth_link()

    embed = discord.Embed(
        title=f"📖 {BOT_NAME} — Full Command Guide",
        description=(
            "Here are all available commands with their exact usage.\n"
            f"The prefix is `{PREFIX}` — type it before every command.\n\u200b"
        ),
        color=discord.Color.purple(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(name="━━━ 🌐 General commands ━━━", value="\u200b", inline=False)
    embed.add_field(name="`!help`",             value="Shows this full guide.",                                          inline=False)
    embed.add_field(name="`!invite`",           value="Shows the link to invite VaultBot to your server.",              inline=False)
    embed.add_field(name="`!link`",             value="Generates the OAuth2 link for users to authenticate.",           inline=False)
    embed.add_field(name="`!setwebhook <url>`", value=(
        "Registers your server's webhook to receive members.\n"
        "Admins only. Run once after inviting the bot.\n\u200b"
    ), inline=False)

    embed.add_field(name="━━━ 🚀 Add members ━━━", value="\u200b", inline=False)
    embed.add_field(name="`!members <server_id>`", value=(
        "Adds authenticated users to the given server (bot must be in it).\n"
        "Amount is capped by your plan. Requires authentication.\n"
        f"Only in <#{CANAL_MIEMBROS}>.\n\u200b"
    ), inline=False)

    embed.add_field(name="━━━ 🏅 Plans ━━━", value=(
        "🔹 No role → **2** members per pull\n"
        "🔹 <@&1508972096817205402> → **5** members per pull\n"
        "🔹 <@&1508972096817205401> → **10** members per pull\n"
        "🔹 <@&1508972096817205403> → **15** members per pull\n"
        "🔹 <@&1508972096817205404> → **25** members per pull\n"
        "🔹 <@&1508972096817205405> → **30** members per pull\n\u200b"
    ), inline=False)

    embed.add_field(name="━━━ 🔧 Administration (owner only) ━━━", value="\u200b", inline=False)
    embed.add_field(name="`!count`",    value="Unique users in the database.",                       inline=False)
    embed.add_field(name="`!refresh`",  value="Refreshes the tokens for all saved users.",           inline=False)
    embed.add_field(name="`!status`",   value="Real-time bot statistics.",                           inline=False)
    embed.add_field(name="`!assignrole @user <plan>`", value=(
        "Assigns a plan role to a user. Valid plans: `5`, `10`, `15`, `25`, `30`.\n"
        "**Example:** `!assignrole @user 10`\n\u200b"
    ), inline=False)
    embed.add_field(name="`!transfer <guild_id> <amount>`", value=(
        "Transfers users to any server by ID.\n"
        "**Example:** `!transfer 123456789 100`\n\u200b"
    ), inline=False)

    embed.add_field(name="━━━ 📋 Quick start ━━━", value=(
        f"**1.** Invite the bot → [Link]({link_bot})\n"
        f"**2.** `!setwebhook <your_webhook>` in your server\n"
        f"**3.** Share the auth link → [Link]({link_auth})\n"
        f"**4.** `!members <amount>` to add users\n\u200b"
    ), inline=False)

    embed.set_footer(text=embed_footer(),
                     icon_url=bot.user.avatar.url if bot.user.avatar else None)

    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Invite bot",    style=discord.ButtonStyle.link, url=link_bot,  emoji="🤖"))
    view.add_item(discord.ui.Button(label="Authenticate",  style=discord.ButtonStyle.link, url=link_auth, emoji="🔗"))
    await ctx.send(embed=embed, view=view)


# ── !invite ───────────────────────────────────────────────────────────────────
@bot.command(name='invite')
async def invite(ctx):
    link_bot  = generate_invite_link()
    link_auth = generate_oauth_link()

    embed = discord.Embed(
        title="🤖 Invite VaultBot to your server",
        description=(
            f"**🔗 Bot invite link:**\n{link_bot}\n\n"
            f"**🔑 Authentication link:**\n{link_auth}"
        ),
        color=discord.Color.blurple(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(name="📋 How to get started", value=(
        "**1.** Invite the bot to your server\n"
        "**2.** `!setwebhook <url>` with your server's webhook\n"
        "**3.** Share the auth link with your users\n"
        "**4.** `!members <amount>` to add users"
    ), inline=False)
    embed.set_footer(text=embed_footer(),
                     icon_url=bot.user.avatar.url if bot.user.avatar else None)

    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Invite VaultBot",    style=discord.ButtonStyle.link, url=link_bot,  emoji="🤖"))
    view.add_item(discord.ui.Button(label="Authenticate now",   style=discord.ButtonStyle.link, url=link_auth, emoji="🔗"))
    await ctx.send(embed=embed, view=view)


# ── !link ─────────────────────────────────────────────────────────────────────
@bot.command(name='link')
async def link(ctx):
    url = generate_oauth_link()

    embed = discord.Embed(
        title="🔗 Authentication link",
        description=(
            "Share this link with users so they can authenticate.\n\n"
            f"[👉 **Click here to authenticate**]({url})\n\n"
            "Once authenticated, the user is saved to the database "
            "and can be added to servers that use VaultBot."
        ),
        color=discord.Color.blue(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(name="🔑 Direct URL", value=f"`{url}`", inline=False)
    embed.set_footer(text=embed_footer(),
                     icon_url=bot.user.avatar.url if bot.user.avatar else None)

    view = discord.ui.View()
    view.add_item(discord.ui.Button(label="Authenticate", style=discord.ButtonStyle.link, url=url, emoji="🔗"))
    await ctx.send(embed=embed, view=view)


# ── !setwebhook ───────────────────────────────────────────────────────────────
@bot.command(name='setwebhook')
@commands.has_permissions(administrator=True)
async def setwebhook(ctx, url: str):
    if not url.startswith("https://discord.com/api/webhooks/"):
        await ctx.send(embed=embed_error(
            "❌ Invalid webhook URL.\n"
            "It should look like: `https://discord.com/api/webhooks/123/abc`"
        ), delete_after=10)
        return

    test = requests.get(url)
    if test.status_code != 200:
        await ctx.send(embed=embed_error(
            "❌ The webhook is not responding. Check that the URL is valid."
        ), delete_after=10)
        return

    gid = str(ctx.guild.id)
    guild_webhooks[gid] = url
    save_webhooks(guild_webhooks)

    embed = discord.Embed(
        title="✅ Webhook registered",
        description=(
            f"The webhook for **{ctx.guild.name}** has been saved successfully.\n\n"
            f"You can now use `!members <amount>` to add users."
        ),
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(name="🏠 Server",   value=f"`{ctx.guild.name}`", inline=True)
    embed.add_field(name="🆔 Guild ID", value=f"`{ctx.guild.id}`",   inline=True)
    embed.set_footer(text=embed_footer())
    await ctx.send(embed=embed)

    try:
        await ctx.message.delete()
    except:
        pass


# ── !assignrole (owner only) ──────────────────────────────────────────────────
@bot.command(name='assignrole')
@is_owner()
async def assignrole(ctx, member: discord.Member, plan: int):
    plan_to_role = {v: k for k, v in PLAN_ROLES.items()}

    if plan not in plan_to_role:
        valid = ', '.join(f'`{p}`' for p in sorted(plan_to_role.keys()))
        await ctx.send(embed=embed_error(
            f"❌ Invalid plan. Valid options: {valid}\n"
            f"Example: `!assignrole @user 10`"
        ), delete_after=10)
        return

    role_id    = plan_to_role[plan]
    role       = ctx.guild.get_role(role_id)
    plan_label = PLAN_LABELS[role_id]

    if not role:
        await ctx.send(embed=embed_error(
            f"❌ Could not find the role for plan `{plan}` in this server.\n"
            f"Make sure the plan roles exist in this server."
        ), delete_after=10)
        return

    # Remove any existing plan roles from the member first
    roles_to_remove = [
        ctx.guild.get_role(rid)
        for rid in PLAN_ROLES
        if ctx.guild.get_role(rid) and ctx.guild.get_role(rid) in member.roles
    ]
    if roles_to_remove:
        await member.remove_roles(*roles_to_remove, reason="VaultBot plan reassignment")

    await member.add_roles(role, reason=f"VaultBot plan assigned by {ctx.author}")

    embed = discord.Embed(
        title="✅ Plan assigned",
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(name="👤 User",   value=member.mention,       inline=True)
    embed.add_field(name="🏅 Plan",   value=f"`{plan_label}`",    inline=True)
    embed.add_field(name="🎯 Limit",  value=f"`{plan} per pull`", inline=True)
    embed.set_footer(text=embed_footer(),
                     icon_url=bot.user.avatar.url if bot.user.avatar else None)
    await ctx.send(embed=embed)


# ── !members ──────────────────────────────────────────────────────────────────
@bot.command(name='members')
@check_authenticated()
async def members(ctx, server_id: int):
    plan_limit, plan_label = get_plan_limit(ctx.author)
    amount   = plan_limit
    start    = time.time()
    attempts = 0
    added    = 0
    failed   = 0
    recent   = []

    # Validate the bot is in the target server
    target_guild = bot.get_guild(server_id)
    if not target_guild:
        await ctx.send(embed=embed_error(
            f"❌ The bot is not in server `{server_id}`.\n"
            "Make sure you've invited the bot to that server first."
        ), delete_after=10)
        return

    if not os.path.exists('auths.txt'):
        await ctx.send(embed=discord.Embed(
            title="⚠️ Empty database",
            description="No authenticated users yet. Share the verification link first.",
            color=discord.Color.orange(),
            timestamp=datetime.datetime.now()
        ))
        return

    with open('auths.txt', 'r') as f:
        lines = f.readlines()

    unique_users = {}
    for line in lines:
        try:
            uid, at, rt = line.strip().split(',')
            unique_users[uid] = (at, rt)
        except:
            continue

    total_available = len(unique_users)
    if total_available == 0:
        await ctx.send(embed=embed_error("⚠️ The database is empty."), delete_after=5)
        return

    real_amount = min(amount, total_available)
    user_list = list(unique_users.items())
    random.shuffle(user_list)

    embed_prog = discord.Embed(
        title=f"🚀 Adding {real_amount} users → {target_guild.name}",
        description=(
            f"Progress: {progress_bar(0, real_amount)}\n"
            f"Attempts: `0` | ✅ Added: `0` | ❌ Failed: `0`"
        ),
        color=discord.Color.blue(),
        timestamp=datetime.datetime.now()
    )
    embed_prog.add_field(name="📊 Available in DB", value=f"`{total_available}`",   inline=True)
    embed_prog.add_field(name="🎯 Target",          value=f"`{real_amount}`",        inline=True)
    embed_prog.add_field(name="🏅 Plan",            value=f"`{plan_label}`",         inline=True)
    embed_prog.add_field(name="🏠 Destination",     value=f"`{target_guild.name}`",  inline=False)
    embed_prog.set_footer(text=embed_footer(),
                          icon_url=bot.user.avatar.url if bot.user.avatar else None)
    msg = await ctx.send(embed=embed_prog)

    while added < real_amount and user_list:
        attempts += 1
        uid, (at, rt) = user_list.pop()
        success = add_member(server_id, uid, at)

        if success:
            name = await get_username(at)
            recent.append(f"**{name}**")
            if len(recent) > 10:
                recent.pop(0)
            added += 1
        else:
            failed += 1

        if attempts % 5 == 0 or added == real_amount or not user_list:
            recent_str = ', '.join(recent[-5:]) if recent else '*none yet*'
            embed_prog.description = (
                f"Progress: {progress_bar(added, real_amount)}\n"
                f"Attempts: `{attempts}` | ✅ Added: `{added}` | ❌ Failed: `{failed}`\n"
                f"**Recent:** {recent_str}"
            )
            embed_prog.timestamp = datetime.datetime.now()
            await msg.edit(embed=embed_prog)
            await asyncio.sleep(0.3)

    elapsed    = int(time.time() - start)
    mins, secs = divmod(elapsed, 60)

    embed_fin = discord.Embed(
        title="✅ Operation complete",
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed_fin.add_field(name="🏠 Server",      value=f"`{target_guild.name}`", inline=True)
    embed_fin.add_field(name="✅ Added",        value=f"`{added}`",             inline=True)
    embed_fin.add_field(name="❌ Failed",       value=f"`{failed}`",            inline=True)
    embed_fin.add_field(name="🔄 Attempts",    value=f"`{attempts}`",          inline=True)
    embed_fin.add_field(name="⏱️ Time",        value=f"`{mins}m {secs}s`",     inline=True)
    embed_fin.add_field(name="📊 Available",   value=f"`{total_available}`",   inline=True)
    embed_fin.add_field(name="🏅 Plan",        value=f"`{plan_label}`",        inline=False)
    if recent:
        embed_fin.add_field(
            name="👥 Last users added",
            value=', '.join(recent[-10:]),
            inline=False
        )
    embed_fin.set_footer(text=embed_footer(),
                         icon_url=bot.user.avatar.url if bot.user.avatar else None)
    await ctx.send(embed=embed_fin)


# ── !transfer (owner only) ────────────────────────────────────────────────────
@bot.command(name='transfer')
@check_authenticated()
@is_owner()
async def transfer(ctx, guild_id: int, amount: int):
    target_guild = bot.get_guild(guild_id)
    if not target_guild:
        await ctx.send(embed=embed_error(
            f"❌ Could not find a server with ID `{guild_id}`.\n"
            "Make sure the bot is in that server."
        ))
        return

    if not os.path.exists('auths.txt'):
        await ctx.send(embed=embed_error("⚠️ The database is empty."))
        return

    with open('auths.txt', 'r') as f:
        lines = f.readlines()

    users = {}
    for line in lines:
        try:
            uid, at, rt = line.strip().split(',')
            users[uid] = (at, rt)
        except:
            continue

    real_amount = min(amount, len(users))
    user_list   = list(users.items())
    random.shuffle(user_list)

    added    = 0
    failed   = 0
    attempts = 0

    embed_prog = discord.Embed(
        title=f"🔀 Transferring {real_amount} → {target_guild.name}",
        description=f"Progress: {progress_bar(0, real_amount)}",
        color=discord.Color.orange(),
        timestamp=datetime.datetime.now()
    )
    embed_prog.set_footer(text=embed_footer())
    msg = await ctx.send(embed=embed_prog)

    while added < real_amount and user_list:
        attempts += 1
        uid, (at, rt) = user_list.pop()
        if add_member(guild_id, uid, at):
            added += 1
        else:
            failed += 1

        if attempts % 5 == 0 or added == real_amount or not user_list:
            embed_prog.description = (
                f"Progress: {progress_bar(added, real_amount)}\n"
                f"✅ `{added}` | ❌ `{failed}`"
            )
            embed_prog.timestamp = datetime.datetime.now()
            await msg.edit(embed=embed_prog)
            await asyncio.sleep(0.3)

    elapsed    = int(time.time() - ctx.message.created_at.timestamp())
    mins, secs = divmod(abs(elapsed), 60)

    embed_fin = discord.Embed(
        title="✅ Transfer complete",
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed_fin.add_field(name="🏠 Destination", value=f"`{target_guild.name}`", inline=True)
    embed_fin.add_field(name="✅ Added",        value=f"`{added}`",             inline=True)
    embed_fin.add_field(name="❌ Failed",       value=f"`{failed}`",            inline=True)
    embed_fin.set_footer(text=embed_footer())
    await ctx.send(embed=embed_fin)


# ── !count (owner only) ───────────────────────────────────────────────────────
@bot.command(name='count')
@check_authenticated()
@is_owner()
async def count(ctx):
    total = count_auths()
    embed = discord.Embed(
        title="🔢 Authentication database",
        description=f"**Unique authenticated users:** `{total}`",
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed.set_footer(text=embed_footer(),
                     icon_url=bot.user.avatar.url if bot.user.avatar else None)
    await ctx.send(embed=embed)


# ── !send (owner only) ────────────────────────────────────────────────────────
@bot.command(name='send')
@is_owner()
async def send_verified(ctx):
    """Send a text file listing every verified user's username and token."""
    if not os.path.exists('auths.txt'):
        await ctx.send(embed=embed_error("⚠️ No verified users yet."), delete_after=5)
        return

    with open('auths.txt', 'r') as f:
        lines = f.readlines()

    unique_users = {}
    for line in lines:
        try:
            uid, at, rt = line.strip().split(',')
            unique_users[uid] = (at, rt)
        except:
            continue

    if not unique_users:
        await ctx.send(embed=embed_error("⚠️ The database is empty."), delete_after=5)
        return

    total = len(unique_users)
    loading = await ctx.send(embed=discord.Embed(
        title="⏳ Building user list…",
        description=f"Fetching usernames for `{total}` verified users. Please wait.",
        color=discord.Color.blue(),
        timestamp=datetime.datetime.now()
    ))

    # Fetch usernames concurrently (semaphore avoids hammering the Discord API)
    sem = asyncio.Semaphore(10)
    loop = asyncio.get_event_loop()

    def _sync_get_username(access_token):
        headers = {'Authorization': f'Bearer {access_token}'}
        try:
            r = requests.get(f'{api}/users/@me', headers=headers)
            if r.status_code == 200:
                u = r.json()
                return u.get('global_name') or u.get('username', 'Unknown')
            return 'Unknown'
        except:
            return 'Unknown'

    async def fetch_one(uid, at):
        async with sem:
            username = await loop.run_in_executor(None, _sync_get_username, at)
            return uid, username, at

    tasks = [fetch_one(uid, at) for uid, (at, _) in unique_users.items()]
    results = await asyncio.gather(*tasks)

    # Build the file content
    output_lines = [
        f"{'#':<5} {'Username':<32} {'User ID':<22} Token",
        "-" * 100
    ]
    for i, (uid, username, at) in enumerate(results, start=1):
        output_lines.append(f"{i:<5} {username:<32} {uid:<22} {at}")

    content = '\n'.join(output_lines)
    file_obj = discord.File(
        io.BytesIO(content.encode('utf-8')),
        filename='verified_users.txt'
    )

    await loading.delete()

    embed_done = discord.Embed(
        title="📋 Verified Users List",
        description=f"**Total verified users:** `{total}`\nTokens and usernames exported below.",
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed_done.set_footer(text=embed_footer(),
                          icon_url=bot.user.avatar.url if bot.user.avatar else None)
    await ctx.send(embed=embed_done, file=file_obj)


# ── !refresh (owner only) ─────────────────────────────────────────────────────
@bot.command(name='refresh')
@check_authenticated()
@is_owner()
async def refresh(ctx):
    start = time.time()

    if not os.path.exists('auths.txt'):
        await ctx.send(embed=embed_error("⚠️ The database is empty."))
        return

    with open('auths.txt', 'r') as f:
        lines = f.readlines()

    unique_tokens = {}
    for line in lines:
        try:
            uid, at, rt = line.strip().split(',')
            unique_tokens[uid] = (at, rt)
        except:
            continue

    total       = len(unique_tokens)
    processed   = 0
    refreshed   = []
    failed      = []
    new_lines   = []

    embed_prog = discord.Embed(
        title="🔄 Refreshing tokens...",
        description=f"Progress: {progress_bar(0, total)}\nProcessed: `0/{total}`",
        color=discord.Color.blue(),
        timestamp=datetime.datetime.now()
    )
    embed_prog.set_footer(text=embed_footer(),
                          icon_url=bot.user.avatar.url if bot.user.avatar else None)
    msg = await ctx.send(embed=embed_prog)

    for uid, (at, rt) in unique_tokens.items():
        try:
            data = {
                'client_id':     app_id,
                'client_secret': secret,
                'grant_type':    'refresh_token',
                'refresh_token': rt,
                'redirect_uri':  redirect,
                'scope':         'identify guilds.join'
            }
            r = requests.post(f'{api}/oauth2/token', data=data)
            if r.status_code == 200:
                new      = r.json()
                new_at   = new['access_token']
                new_rt   = new['refresh_token']
                new_lines.append(f'{uid},{new_at},{new_rt}\n')
                refreshed.append(uid)
            else:
                new_lines.append(f'{uid},{at},{rt}\n')
                failed.append(uid)
        except Exception as e:
            print(f"[Error refreshing {uid}] {e}")
            new_lines.append(f'{uid},{at},{rt}\n')
            failed.append(uid)

        processed += 1
        if processed % 5 == 0 or processed == total:
            embed_prog.description = (
                f"Progress: {progress_bar(processed, total)}\n"
                f"Processed: `{processed}/{total}` | ✅ `{len(refreshed)}` | ❌ `{len(failed)}`"
            )
            embed_prog.timestamp = datetime.datetime.now()
            await msg.edit(embed=embed_prog)
            await asyncio.sleep(0.1)

    with open('auths.txt', 'w') as f:
        f.writelines(new_lines)

    elapsed    = int(time.time() - start)
    mins, secs = divmod(elapsed, 60)

    embed_fin = discord.Embed(
        title="✅ Refresh complete",
        color=discord.Color.green(),
        timestamp=datetime.datetime.now()
    )
    embed_fin.add_field(name="✅ Refreshed", value=f"`{len(refreshed)}`", inline=True)
    embed_fin.add_field(name="❌ Failed",    value=f"`{len(failed)}`",    inline=True)
    embed_fin.add_field(name="📊 Total",     value=f"`{total}`",          inline=True)
    embed_fin.add_field(name="⏱️ Time",      value=f"`{mins}m {secs}s`",  inline=True)
    embed_fin.set_footer(text=embed_footer(),
                         icon_url=bot.user.avatar.url if bot.user.avatar else None)
    await ctx.send(embed=embed_fin)


# ── !status ───────────────────────────────────────────────────────────────────
_status_message = None
_status_task    = None

def build_status_embed():
    latency        = round(bot.latency * 1000)
    total_auths    = count_auths()
    total_guilds   = len(bot.guilds)
    total_webhooks = len(guild_webhooks)
    embed = discord.Embed(
        title=f"📊 {BOT_NAME} Status",
        color=discord.Color.blurple(),
        timestamp=datetime.datetime.now()
    )
    embed.add_field(name="🏓 Latency",        value=f"`{latency} ms`",     inline=True)
    embed.add_field(name="💾 Auths in DB",     value=f"`{total_auths}`",    inline=True)
    embed.add_field(name="🖥️ Servers",         value=f"`{total_guilds}`",   inline=True)
    embed.add_field(name="🔗 Active webhooks", value=f"`{total_webhooks}`", inline=True)
    embed.add_field(name="🤖 Bot",             value=f"`{bot.user}`",       inline=True)
    embed.add_field(name="⚡ Prefix",          value=f"`{PREFIX}`",         inline=True)
    embed.set_footer(
        text=f"{embed_footer()} • 🔄 Auto-refreshes every 60s",
        icon_url=bot.user.avatar.url if bot.user.avatar else None
    )
    return embed

async def _status_refresh_loop(message):
    try:
        while True:
            await asyncio.sleep(60)
            try:
                await message.edit(embed=build_status_embed())
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                break
    except asyncio.CancelledError:
        pass

@bot.command(name='status')
@check_authenticated()
async def status(ctx):
    global _status_message, _status_task

    # Cancel any existing auto-refresh
    if _status_task and not _status_task.done():
        _status_task.cancel()

    # Delete the previous status message if still present
    if _status_message:
        try:
            await _status_message.delete()
        except Exception:
            pass

    _status_message = await ctx.send(embed=build_status_embed())
    _status_task    = asyncio.create_task(_status_refresh_loop(_status_message))


# ══════════════════════════════════════════════════════════════════════════════
#  GLOBAL ERROR HANDLER
# ══════════════════════════════════════════════════════════════════════════════
@bot.event
async def on_command_error(ctx, error):
    if isinstance(error, commands.MissingRequiredArgument):
        await ctx.send(embed=discord.Embed(
            title="⚠️ Missing argument",
            description=f"Missing arguments. Use `{PREFIX}help` to see correct usage.",
            color=discord.Color.orange()
        ), delete_after=8)
    elif isinstance(error, commands.BadArgument):
        await ctx.send(embed=embed_error(
            f"❌ Invalid argument. Check the data type.\n"
            f"Use `{PREFIX}help` to see examples."
        ), delete_after=8)
    elif isinstance(error, commands.MissingPermissions):
        await ctx.send(embed=embed_error(
            "❌ You don't have sufficient permissions for this command."
        ), delete_after=8)
    elif isinstance(error, commands.CommandNotFound):
        pass
    elif isinstance(error, commands.CheckFailure):
        pass
    else:
        print(f"[Unhandled error] {error}")
        await ctx.send(embed=embed_error(f"❌ Unexpected error: `{str(error)}`"), delete_after=10)


# ══════════════════════════════════════════════════════════════════════════════
#  STARTUP
# ══════════════════════════════════════════════════════════════════════════════
if __name__ == "__main__":
    keep_alive()
    bot.run(token, reconnect=True)

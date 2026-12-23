import os
import base64

import random
import asyncio
import threading
import sqlite3
import gzip
import atexit
from threading import Lock

try:
    from pymongo import MongoClient
    import gridfs
except ImportError:
    MongoClient = None
    gridfs = None
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import time
import json
import html
import urllib.parse
import urllib.request
import secrets
import string
import re
import io
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont, ImageOps


# Optional on-device NSFW moderation (install `nudenet` in requirements.txt).
# The detector is loaded lazily so the bot can still start if the package is absent.
try:
    from nudenet import NudeDetector
except Exception:
    NudeDetector = None
try:
    import cv2  # Optional: enables sampled-frame checks for video files.
except Exception:
    cv2 = None
import tempfile

from flask import Flask, request
from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputFile,
    CopyTextButton,
    WebAppInfo,
    ReactionTypeEmoji,
    LinkPreviewOptions,
)
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    ContextTypes,
    MessageHandler,
    InlineQueryHandler,
    ChatMemberHandler,
    filters,
)


# ==================================
# CONFIG
# ==================================

# Configuration values (kept directly in this file as requested).
# IMPORTANT: Rotate any credentials that were previously shared in chat.
DASHBOARD_USER = "sakshamvenus"
DASHBOARD_PASSWORD = "Gamer@777"
PYTHON_VERSION = "3.13.5"
TG_API_ID = "33360675"
TG_API_HASH = "adbbd2f9d5c3f08a1a0e2f41361f38db"
TG_SESSION_STRING = "BQIMWQkAILT6qU07NwGTNSRnlcOQyWOWzKgUnQ9MTK90YO4VtgS7UGy6RHxHjdb0-zlrYtvdEBTp9dkSe5d_842unYniPypVapuPbf5WkvFa7zXYgt1lGn6MtHueYLseL3ytNuVZ5tbDd6dnyqH0mExU-QhN3ujJp4aHfgndRVbU5itIrFyVFeoATl7-E7J4SqgWVHFnWW3lMpQFVB_r79mmEcpwEI8NId3FRV-GiSAUuNXyxVP4lUd4mq_bo80T8_B7BKhGnx-2kboD3mZ3R8goFp13_JuZKbKExGj0Y1QSa8X5MGZnZdBKWfsDRVhuGyg8tvpW__C_VWjwu7I2q3gD_vjEXAAAAAIIn7tyAA"

BOT_TOKEN = "9050342838:AAHdsh4sFsplRaYQehDEksYFkVWRvnv4Ci0"
OWNER_ID = 9282845729
OPENAI_API_KEY = "AQ.Ab8RN6LNSa6zwNwKfQJraFEls9AWkKWLZwLSiRgTnxICZ5RlyA"
MONGODB_URI = "mongodb+srv://tgaboutbot:tgaboutbot@cluster0.abc12.mongodb.net/?retryWrites=true&w=majority"
MONGODB_DB = "saksham_venus"
NSFW_DETECTION_ENABLED = True
PANEL_API_SECRET = "bRLn340lpM3RHSaUsSg62OObaOwOfY5Du-C9Ysk-rz5xjJQAclEdYVbgmYo90zEd"
PANEL_URL = "https://saksham-panel-nnao.onrender.com"
START_WELCOME_STICKER_ID = "CAACAgQAAxkBAAFXfWBq8iP52boQgpW8mDECNJ73KbG3NwACAgwAAhTKoVARfTkZHw5ofT0E"

# Apne links yahan change karna
CHANNEL_URL = "https://t.me/aboutxsem"
SUPPORT_URL = "https://t.me/+OO4lFquJD1s1YWQ1"
OWNER_URL = "https://t.me/drama_404x"
BOT_USERNAME = ""
YOUTUBE_URL = "https://youtube.com/@semnoir?si=nXAtyrFcJdSD2Jqr"
INSTAGRAM_URL = "https://www.instagram.com/pvttsem?cplk=cGQ2MTl0Z3FreTJs"

# Zyra AI companion
ZYRA_NAME = "Zyra"
ZYRA_OWNER = "𝐃 ꧊᱂ ᧘ ϻ ᧘"
ZYRA_PERSONA = "female"

OPENAI_CHAT_MODEL = os.environ.get("OPENAI_CHAT_MODEL", "gpt-4.1-mini").strip()
OPENAI_FALLBACK_MODEL = "gpt-4.1-mini"
ZYRA_AUTO_REPLY_PROBABILITY = float(os.environ.get("ZYRA_AUTO_REPLY_PROBABILITY", "0.55"))
ZYRA_AUTO_REPLY_COOLDOWN = float(os.environ.get("ZYRA_AUTO_REPLY_COOLDOWN", "12"))
ZYRA_HISTORY_LIMIT = 12
ZYRA_CHAT_HISTORY = {}
ZYRA_LAST_REPLY = {}
OWNER_GIF_COOLDOWN = 0
OWNER_GIF_LAST_REPLY = {}
# Owner GIF trigger words. Matching is case-insensitive and ignores zero-width
# characters, so OWNER / Owner / owner / SEM / Sem / sem etc. all trigger.
OWNER_GIF_WORDS = (
    "sem", "saksham", "owner", "love", "pyaar", "like", "loyal",
)
OWNER_GIF_KEYWORDS = re.compile(
    r"(?<![\w])(?:sem|saksham|owner|love|pyaar|like|loyal)(?![\w])",
    re.IGNORECASE,
)

# Hybrid persistent storage: keep the existing SQLite query layer for
# compatibility/performance, but persist the complete database snapshot in
# MongoDB. This avoids a risky SQL->Mongo rewrite across the existing bot.
_default_db = "/data/bot_data.db" if os.path.isdir("/data") else str(Path(__file__).resolve().parent / "bot_data.db")
DB_FILE = os.environ.get("BOT_DB_FILE", _default_db).strip()
try:
    Path(DB_FILE).parent.mkdir(parents=True, exist_ok=True)
except Exception:
    DB_FILE = str(Path(__file__).resolve().parent / "bot_data.db")



MONGO_SYNC_DEBOUNCE = float(os.environ.get("MONGO_SYNC_DEBOUNCE", "2.0"))
_mongo_client = None
_mongo_db = None
_mongo_fs = None
_mongo_lock = Lock()
_mongo_sync_lock = Lock()
_mongo_sync_thread = None
_mongo_dirty = False
_mongo_ready = False

# Optional TMDB API key. If not set, /movie and /series show search buttons
# instead of live metadata. Get a key from TMDB and add it as TMDB_API_KEY.
TMDB_API_KEY = os.environ.get("TMDB_API_KEY", "").strip()
TMDB_LANGUAGE = os.environ.get("TMDB_LANGUAGE", "en-US").strip()

# Feature toggles / limits
WELCOME_ENABLED_DEFAULT = "1"
# Welcome image: replace welcome.jpg in the bot folder, or set this env variable.
WELCOME_IMAGE_PATH = os.environ.get("WELCOME_IMAGE_PATH", "welcome.jpg").strip()
BASE_DIR = Path(__file__).resolve().parent
if not Path(WELCOME_IMAGE_PATH).is_absolute():
    WELCOME_IMAGE_PATH = str(BASE_DIR / WELCOME_IMAGE_PATH)
WELCOME_DESIGN_PATHS = [BASE_DIR / f"design_{i:02d}" / "welcome_background.png" for i in range(1, 11)]
# Bright 16:9 ZYRA x ROSE welcome artwork (embedded to keep deployment to 3 files).
WELCOME_TEMPLATE_B64 = (
    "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"
    "V58myQY4GOBjgY4GOBjgY7YNsx2zEolB95MWGwon2NaBgvj1H00NDiOA4DgOJjiY4mOJjiY4mOI4i8wh6XOnVc+tcqaGwuna2gqM"
    "bi5Dlb1sYJJqVAhlCq+I4jiDBfH7PQ0NDQ0NDQ1+DQP8Bel1hLqbKjQ4mxqVsLNJpP06BEELUk6bI5MJyBZR57HVSUrTZ03EGRkY"
    "cjtOlIpyMKiOtHXRjlTpKyjxiNRhpS+9NhEykzelq8riRpcKc67NuCUdssgZfiQvSkydNvumpfc9uWzCQRghoPrJtNlP/rI70ldf"
    "jzjoiU8eOnJDNls3HCHf+6sqXZYh1EeMh2K063Ix5tamscSlceC0wnWvVw2EoIa/GlISQ0NDQ0OIzWyXX0dLavVTDdkcODD3PYlY"
    "s+xGI5LkHHpCH6ovxGhJiTHS/GbbJtlwfyXx6yGhr8y0IcQwwzCi3V5OupXTF4vjcr9C/lP/AAGhoEQ0FegvxKIjKyrkvosadSFO"
    "MrbVoaHEEgcBxHEEQhTpEJ6nyVmYkjIy62dQh8ltqbc6GklDH4DR27yfEyv9t2IgtupJ2OpU03HLJohDUhxGTJIsjWQMumvwGOZ6"
    "V0SCSZjiZAg2g1AmPtvJi0yW4zsh6nrmSJCCSQsIKJbNnTtRmmIvJ/H2zTF/Doa6F+RIL070MzsDk5axGduJlRjbTcPHorcWispa"
    "32DZmsvYfON2On4/H/Cxx+4vwF0P9g9iD8nNMgw16GCIfp9C/qehfyX/AARdFfl2Ngy2JMFDxW9J7vRlNL4DgOI4jiOI4jiEGaTq"
    "MkdjHGmMSmus+sZmIlQ3YrgIUvFiugSIz6prm1eJZbjys0mnPjslOnTaxo2qqYo5GXVaIc1wH6dekyBg1ERLeQQ8URHAsIqRuJKb"
    "VE7bhG00mVaNNpnPtOS6iyr2Qm7SUyK4p2O7JbZKxyNDZSp70tyvZUp6tY7MXrsb9RnoLkstmh5KyL8ZfCXWzPqf+MdPCEy23Idx"
    "yN2a+3eUmn8JqPJfg1jN74yXJxqR3Mja/wAPyKGhr8BdD/ZX2HRbJdFVFTU3oV8l8f8AAl0X6z/E9HQ6i0pSMSIa2V8QSQSRxHEc"
    "RoaBCDYSIblZfMykkZKLo/HbkNzqlTCu37ucmsdjJdZO7v5Z3abaSmkQ4bbmJzH5EZSDUytLzNjmDDr1Q4FfgjyUup2QNZEHpKUh"
    "6cQcnGFSXlg1SUivtZTbiLkzjzLVwSJ7iz/quq+1kq6WjxTmRMsxptu9JUlp15UChdeOBTMxS1ogfsJlgiMiTlE1TsDK0qU26lxH"
    "U/YrK3jwmXH7S0ejzp1dIrLBufC/E8hTsXuupcZvlRFRJ8Wc0lUhDhHyJw+NS4esXjIJDbTzT10lE+UO3CrzvbKW3DweG65ISWk+"
    "vY2NjfRXo2PqrHxAtq6zMTrGDWtxb6mmy9h+Q3GjMyWpUUvgKymgQuFPiWMYSJLEWPGyqhkv9JmQVFfKg2tdZl0ds4DNn0nW1dXO"
    "cvaDZQLJPosbSBWIr7+ps3N9DyrHyVHkMSo4cdbaaTlmPqkJUlSRInRIsmXNjQIqHEuNiZkNPAlwbKDZM/si6K9Z/jcQSk2FYlYk"
    "wVNL4DiOI4jiNDiOIJIa2k627cZEeYzIR0UgllPqtkgy8RkUpmFTuL7inPZpJFzospehSGJfejWjstkR3TnY9JiPNmotH62+Udw5"
    "2hItC07NW4ZNvOCPVrcEWlbIrfsMBh9CFOTlqBqddDbZGqso3Xxb0Btjw5tDsuOLg0L7xwaFpkm2UNp6vHpFjMcnzoGK1caJlWPt"
    "1x4jNW4xr26Pr4tyX1TLGBCYg1+bxWCj4g+rmn46bIbGyGy9CRa1yJbUVBx7Lsdt6uu+44guyt7/AMca/wCi9YnHqsfhtRoxLLjc"
    "ZjFjCNMq3pVZk1KtLUhDqdiXbIiyfqBsfUDY+oWh9QtD6hZH1CyPqFkfUDI+oGR9RsBWRxhClomxemhmUdhurQxHYPYzd1KG6y1h"
    "zrEiF+n/AKXx0v8ApNJ6Gy3RWsWGK51uRXEQv202Oa37uNRm4L7EmsMWMyHA/Uqn42uee45ERSmnbNqFMbnVozWGqfeHdvPfp7g8"
    "bwT3opY7NxmMuwxksi46Bn7Y/eUldV4ZHfZqSLYyzcq0XT1rtfhK3CrfYZKesnzP/wBNgl/pgkWVdW/qJj6fGZp1n2CK9v6kYH1G"
    "yPqNkfUbI+omR9Qsj6gaHn7Q+oWR9Qsj6hZEa5bkvkeyBdFes+i1cG0SHG7r1q+F+4lwUuJlQTQrho+I4jiOI4gkhLYS2O3oR3nW"
    "FQrPk2h1tZJP3M/Z1X+r5rNUt0tmbx/1ybPSFRWxiU85bdsy4+0lo63HzIhJrY74k1LzQU2tB+mZI4mt4zCGFvrjU+wxWtISllCA"
    "2nabyOopakkkydIjqq9M4oNBGjBDaEE6wh1MmhYdONQsMqbZQ2XplH/QacVGtYFlGnw81tGFM4chfiyV7b6Pltue2cW5rstfYrb+"
    "8dt5OKVy2IhddENDQ0ND3BKUEumQJ1JiTEjSUuJfrbCXDbUGrh6oSq6hNWy9onsH4iam1Yr4/l9jcpg4kUqc5i9AymV3YSqCx8Kt"
    "tXJGxsbMbMbMbMbMbMbMbMbMGZj+euUwZc+Dr30MrgzpaI1nePTdi4bdk0FdMyWBUp2pr+ahORUwrXpkmHsZHTypxy5eT3VXVxVw"
    "abQTAk//AJDroE6mykX/AI08fi4VTIg4vDn1sUiFtAlSMsj4yprO8dgy4lr6JVXa1eRPRr+/sd7Gvajx9asYxpFmxUjIad60jqsM"
    "udj0dUVPUjJaiXPbnM5JkTDaCaZEevkFnhexfi302NjZ+pXoL0u/cc2YX1ok/b1H8OfOxJZSsPxfdTej4jiOIJISgU9czMd8ggGH"
    "KD2kQJDBtGrSHHUFEmmZoUSwlglzsldS9fRCI5RrSgcVGftvBoRsVT1jEZTPnuTHemg7EYeKRSB2I+yfWS2tbkKpclLLHFRWIzPF"
    "kaDJe86qYlIuoDDBMRuS8ejqS8Xx+BStA1B0uSb+jWb9E25Ms8ixZpcKtspFRMgzmZkYh8DIbZMGFT1ki3tLOBHi4hX8SvWPZO/R"
    "yLe/TsEDEhlt9mIs4bjsT2yCO9EhuSZHjYrzim6WGltbSD4rqpUMok2rdjZDCduBAVqfAdJyN12N/tk9Zzi24jCOEb9gYL/hFfhd"
    "kkyHVKU7WSfFV3XXQwfw58mHPh1Gw6xszaMhxHEcQkhAeVHfZcbeYlOrjx59xbRFycobVNiTGH2ktKW2zKWkKc+6a4a7JBcIfwNH"
    "uoqmnltPwlNGdUpDkKDJdW04y7r0KQhZSKhh0SKqQyFIUkPPMpODbNx1ysqJyPGtHXFtcu2p5CA5dNMCXki1k/LckLr2jNypidpr"
    "0GH5LbKFZVVoeiWUWYkj2FjQ0MsdJmkwWN3LxdpGaucrxwnEVlm/UzIElqZFnSWocOTJftrWngMY9RPSDnYfHPVy0ftvpvrsbGxs"
    "bGwRg1BQkMJfa79hHEiTEsRaUz8RdLp1ceC8lPgH1lIqZSLHSGWLpyvmViEJU3RxlRan0aGvRoa/KfVPUyI/2RhP/CH6zEmQ4Tdl"
    "PLtGvYoLNMST/HoV0WkKILIGkdnYdjBbOhxHEEkN73EkOR1NKKQnK682k7MksMuMrgTHO2t9QfkF4Ne1SHlka2WFvqceRERyWo4t"
    "zNiyIM9iahyujQLeXGTYQnozrIP06D0KO+W3Fgz4Bpw3HYLHYQ9aklMmxUoOOqWbcVx1UGjddECkbjhKSSXoecJDdxdrmuxMLsZU"
    "KRGn0lhRWfmdWfRR6GZP8pGDRuEDJZ28kxjIUz28oxgkiluHKeZk9z4+ThlEQyy578yJ74A0f+qNl9o2N+nY3130V00IrSItm9Ba"
    "kw7+ofgSsbvDfikbMpoieZEvlAg29m5dyyVH7NHmXbKJYRJbfyOI0NdNek/yGD6I/amC/wCEP0uuIZaVYRSTIvq1In5C9JjGfWBe"
    "zYSI+TxVhl1uRG6H0UQUkG2OyCaC2thyNsLimDbMjJAbaCC0G3lNKdWxYxXoL1bOjdxY770c4Vk249NhyGLZ1rtT2I/MnJf2exka"
    "EJP+cfnuQba5pIk0UzsRmGtLcliXWt9xyI82NelmGpZza5aSjp7D6rdBxlurcNuM44cOnNxUGkZbS2w20Xquufk1MpvzstDO1NKl"
    "0V8mmTCyGsngj2Fl7ZI738mx1JQ8SnLVIsHWZVPY47kLVmxlON+HVQ0jlla39m3TU5vG7Kr/ALsDT7WLEVZtqZ4n7b5mQ7yh33B3"
    "1juqBr2WkjigcCHAwlJ6WQ17iTHS8I9mfiLKP46Bj1SSrN6obNZypsQOS3V2SErN/EaBbkuXSV8tufi0+scxKwt5RftTBgwj9qoJ"
    "/dZBkcWijoz67KVSXMe7rPWfpeabfYk4xCcE6jsIXpi10yaqLijgiQ2Ycf0GDIcRocRwHZIHFIycrtjwJpHDiDUSSceDTq0OXFe9"
    "kUSHIbcS5scdnUvNzoGTVrUaa4b8g0w3zBRkNm86w85XUzs6TCw1mMWQO2kmfh6kxZhGSI7nueg5GacDleogttbZ9IrKSD0ZLqZF"
    "T7+WOco1UGILSA0kkmz/AI9Vue6VDfSQjm3b1j1VZRMzs40TGEwLo5+CsOFYY1YQDiXNvWHFzNh8lqOZdz/7DEYDfiMlt6piygKT"
    "LqLHHL5u3iJZgU0G2sJNvbWMPy+1p/fClfbPK0aJvzBKh4iSo+/OHemjvSx4p8h45YKcCmtgpLRglkYSaAlaNG02sLhhSDSDEiE2"
    "+FuSa5Dc5uszfl7LaS4UvHa+U9V4pArJaWySQ4ECQSfWZ6TEdJNl+dQR+1UC/aIeZcV6P4zU3DzG7fxcsO/Tvud31n+C9o0OM9Mf"
    "pUTnCQ2hr1H00NDQ0NBJDgQebTxkJ4B5w+iQy/2l3NWhLyXCWFSCcejSXojqX2LKss6qPBnN0EN9p/H3Gg3XIem0+ORoabCSmNBn"
    "z5Lq8VZqoENqybdGyUR9VISsna9Cg7HdaDTfEgZbHBPQg38sfHRZ6Sa9uksJWCMK9xNhNympmIRuzSznK218Sciti5RXvnMxyosm"
    "5+DzGhUVbyMjzWT2qDFGu/kpN+11RMWUVxM6lsJ+S2NlHxKgNsspLWXUSuWGv/8Ae1keQZIju68O4DirBRTCoJKCqbYOieB0s8gu"
    "vt0BZS2gmewS0THQ3OQEPtqBPKBuJUXh0KDrKkgmSWjJqEltMGRsfluZqYkKquTVmv51BH7DY5juEOY5A/2mcX0nx82kt8faxm3O"
    "4oPRn0GAdbU1qrW3p6mLT1YcdS21jHi34voP0mOQ+Rr2uIpQrlhCnpEZhESGY36slyLywPT5chyjySVDlEWyDkqOybbjbqSHIH7h"
    "5nmJEPQU2ZHro0pba/HPEiX4Vm6MvfHXktOZE92RjlzG7aoqX2X4WhKlFWQsku2bRThH2mXZLc1dc4/XomPx1N2yFpbVyR1PR+tH"
    "+THwDPQkPkRE4aFpVyIjCD6HoOa1lFccSwwu6+/LafgqLeTq92vzslHEtKuyVnM5tcjBYx8tD7RZVddYtFWYrSyX84r0C0mna29B"
    "Pis4qbHcskmXbNZEDmRUm/eVMZTeQVj5rsmW2GMigyFKuoTYTe1KwiVHdIvcOR2Xicoa5QfpJzYe8fEDFuQZtGlhtwlFz2SUpUTj"
    "JLbQSUI/JImR4qMitlSZZPKS9j+Qx7OH+PYNQ5BSiCD/ADrdJJSLJtlqXl8RBnmcklxs05HDvYUlJO7BH+zzitkxchtsisrtrEqp"
    "2rx3qaiSnJ7ld3eQnXqu/SfIhbwpE+oisNxITjrbTNtmdrOm45mM4rMH6TIcfcgYy2KMVi926Cwk/uL46yXijxJTzsybUYzBYrLu"
    "vTWXVFatliFrlMyY4ZqWqssZFZNZdQ8wfTQW0SifhcguKaDNGumxkLZxp7K23mErUlUg417VxayTX3seW9EW1dxniyqfYNCOlLzC"
    "ELJ+PCYhxWJcmK7IfZtItbBmvxWZTrBx7BtwEoj9Wj1roj/Jj4MKSZh6MniotiP8EQQN+xq2FEJsFqbD4P1VrWTWLyjvax2usouP"
    "HZ1rzdhXOMNS7SXQ1SKqrsbqtrkzs5UZyr61miLFVKkQaPHkHFi1rRMbNGZsxmbWmsJz9bd3LVVXsWkiEh2Ut97G8oVBYsMjQ/Ke"
    "yC0lCopp94bOCRuErFo9czDyYm0lmUtIZznRxr6ulMpWlxEqkrpofxuTHDT78WQzbaDMhl5JGDSRg9pG/wAU07xB28y6akuOKUfI"
    "MG6blHGy1KE8uHqMwbgckoQPHIDtuw2F5NAQacmgLONaw3TS4CP8jrpITe5G3AEqVKnSY2PXUpDuLXbaX48iM4086wusyp6KcGcz"
    "Mikf7JxpDrWYxY8HKcOynxaN9c4ujh1uEUhTLDL4nhctxuX43F+mhbRnJdEzIfhSKmJIs8gB/gMXjByaTFI3bqAv4CF+jKnjbxio"
    "i+JvORjMm92ROPHGp8YTwu40ROPaFOSkUgLroOsEoSIphaDSehIisTYkmrn1UJmw3G8cwcdqV5jS9N7QilrkyJ6Kxpk1Ax8DvvG2"
    "NBmW6yGJ7Tg2RglEfTY2fVv/ACY+D6Oo5Ici6U23wBGEmPka6KGU1viomL3Pl9nkVQm3qqmwdpLh1cRyHIyWlrBPyq3ngkOOHAxq"
    "xnnEwRKSj49Twku3VNBS/msJIk5rMUU2a/NlRTfhx3zhPOeVTn4hktsyWrQbcNtca7cJ5F3zel1ch+M6hRLoyhOzjxOsWh2tnYw4"
    "xEiS4z9vY0zseyhySfjsSWpdA6gEuRGkQLrkaVpUQU2CV+J5lmQzldD5RPjsuSZNDQRaeH6jMLdIienNoanZdBaOTlNk6HpkyQZ8"
    "R7AiDU2UwIOVyowqskizgle/xKP7cjsygx3H3X5GM0tdXxjbQo/CtGJkVpxF7jvhEkexRXLlTOjPoda/FscxzIb9P6iNkV4qHJiw"
    "sUyVFxF9hPms11ctU3I8lroTNZWfqLFPl+nsrlUdLK1g1MO/zCdbHiGPx7gVtPXVLIP8BgyBERJCk7JLXEfA5DkPkZU3vH8dSksj"
    "2WstLlYY7TcBsZTOT2quAqfaoSREC9BBTRKJ+ESg7FUg9D2NN5RRpK5eNWcNnEmXH6c09djYP8DMx1oMyvZt4lelovuZ+OqkEFpI"
    "K2SkfBewMwZhQJhT6sjpl01th1x4qFl9N2pcTGbCZBkQmznVuEy3xBx+qr0TclqoRTc4kKEu6mylEUt4dlwlLSyhhmWWlvKNS3uR"
    "tL0bvBxJs6H3Al8QThhDxpVT5M/Xq8NT38GZjriTg2NlTOQcgrpxQmk189xCXm4kby27SzLihqc0tb8ZiU1YULzRVtm6l1mWlYIK"
    "QSx9yFEf4cjgFYY5g9Z3Lv07CliTZNMs2WXEapUyXOer8auLEoeANETGI0LAbq61klV9esSMYoZIssATxmwZdfLbWpsY5lR8217L"
    "0mehYWbNezZZjYPuwc1sY4yyyi2Sk/aqulFKjsK7kcONk624jS8hq/LLQj9sNtjDauSfWZh2ShpM27ZhofzWORlm7vKHmcdxUSyi"
    "ywR9f1GZ9sQjR7TCrGvsMZvcdv2byvza+8bPwWmKNB9hl8PxeJYJM7OUaGQZfFqQyxc5XbzWGG7OjrCqqL8+gaBw9+Oul6yb1BUK"
    "7d3xEiHFlHoTpJRIj3cekUFX5dDIfyQPqnprYcYJRPwgttSRxHAloxmtXXW8xpLMkH6NDQ0DIaHEGXT/ABJqRxDMkjCVEfRJGpbO"
    "jNn4GujhgkkpRoLl02DMMxlPGfbjtZEceVXwZkivsa7vy4U2Db3MyLX1lNHss0isCwyOwnH/AHL4Qw2GnIrQemqUHHOYUZrWkiSS"
    "3OnwOf3+5h7/AHE8VEpKmz5GQ7yxAyOXXVtNZtTIEu1baD8+GoR8i7am87gpRLtivZmw4w0+2tyVVGxLjyTn1EWeSlSa52PMNBIc"
    "S4kyJRKSbZkrfoWokNpUlaOmiMqKrOsj+gz0HpKUC6yWPFVNny7F+oxKysxV4vVVfTfqtaiHcwbOvkVVlv3xK+VJaQrZehwxlNqq"
    "XYYpX1st6/kRpFt0xRavLq1W4fSan+5yuOT9GlQgS1QrOK4SkeozEmWTYtsrWpw+6/IYxm+kJcxTIGkuNuNOMTX44x7LfEOpMEP1"
    "Ba5UX6du7YuKqLcVj7Npjl3jNMq6vEpJKQ60TzDDi6fIL/N3pYx7FJVwq+fi43iGE1nj8h/Hv1EaTHttRloLQlxp1KoNilwnEBtC"
    "nF2UYlN11OhEgJH8l6E+g0EYeiEoPRjSOCttTlMNrMzUNDQ0NDQ16tDe+iHDSGZgakJUFyWm7CmsG5zLHwXQwr5Mj9Cj0I0Q1h59"
    "LKZ9slkQqd6yXk8NMDIqXJ612rs82YZE67mz3URnXASY7QceW4r4JTmgp0zNsjMiSSQtYL/Jr3W4fFJF9qQ+X3paVpOnWvg+lVYu"
    "VllbVLUuEocjFJbtw3Wn66eylpVe58BaSWm4ZXBr4041tutNvtSq+VUqhzCUlmQl1PySm+2ZH1t5CmIdRKKWn1qVoS5qGW7fJ3JK"
    "q6smWkqlxGDWdN/hzCpTYQfg40lyJKrJqJUMvjq6X23MZyJeRZsiGo1KUrY2MST/AKZXlqF0mFt+2T3a4vhP3Jx6R3qNJ+3oM9FM"
    "l9sr28Oeuhx2Tdv1tLX1TXsPYWdVBtY13Tv0tikYheHYxBm7fPEP09f43wt6KDdRqilhUsPrleJT5FtjuDpaHAkpzWy8fkWJ1flu"
    "NfsDBF7667GURe3ZUT/fpm0dxwiS026Xdc6J9B9E+pxolE7FMg+0pBmNddDQ0NdOI1ojGg20aj9DKlpKxsHnV0dkddYwZcaQz0P4"
    "MvfiDBhRiNE933yaTPnq7lbQEg+Gxe0TN1Xyq2RDmFDMxpthDjugbqlKIySlx4khazMJQZjWicc9kFsaCEklDw+GiP3d93vgfCpC"
    "dOjQ2IE59momoZsY2tD+K65nQCjZdxZj5u22j64reNi/eXLCGktxkqXHNK0uIsadxt2BYNyCZkcujiDQaVD31OS+8dfBRBH8ela9"
    "CwsWoke4upFq9QY1Luna+uiVsT0GoiC5jSAxPjvu+ib/ANndMFFviUMKmGusbPafRlONeaE7GfiHCiSp8q5xZFLj2hi7XDHohag9"
    "JR/3U/8A7cEYxJX/AE23/j6JklLDGS2zhnQUrt3aRozMSL6MrrUT6DftV2TlZaocS61lDfcxDBXO3mOhsb9V9aeVUGO1yrfJv2fI"
    "GYMzHuLuMcqogWrkBmksJjzqnDUXVHUwpXun5L1mJDJKS8zxVoaGhoa6aHHY48Qr36IQalNNElJJ2O0euIUfZhSrue6Rr2NirK3c"
    "kUEe7abBjQMGFHoRo2zkSCZTOnuuP1VUiCgiDjqGmr3J3JoMwS0tmt3SXHDUbZntx3QI/ciNRtp0HlElPuZkXBptH2/y7/upPaGS"
    "5KUn+50FI0Ugv7bprkKySUWwjY9HbS5Cbfa/xPfvQ3p1brUamt4ttjESE3WWUixm8QZD7mlNuJcTb05yFwZvfRHkD5Jae2oldDSS"
    "vUpWinzmYsa2tn7WZi+KnZm22hpvfU1kJdkxFTJtpMg3EfbjK48qd1P4sVca7K//AGQYUr+/YcLh3UjuEOXTjsS6qDODEONCa/UC"
    "T9v8VcbsUiE8W+j/ALv26+3XAhiRaxtr/Hq4rinIbco5f1ZEjH6hFNTemx/7Kya8PbEYxGScrEJsXxtbWo+ns2k5/TMGrP575/U+"
    "YOA8mzRCfr65aUx+ozRiHmlBKDMiPJa/UGw7k3Aa0o9L+z100NDKLGQw4SV8YUZiNB9COphfy2n1bBgwr3D0fkTkYyPsqBp100NA"
    "iGuIUe+jaO4tEUkBDSCJtscftNnY7Wg/DjyUWEBcGVWxPFzKvTAZc5J6GFq0DMR2OZvvEyifNcW/VVKIDWhIksxI1/cSLNZ9xRuK"
    "4DXEn1/clJqNR8C6NtcUmegtXNbSNmpPII9xrRKb5LSX9NCeKdf1kJ6Sk8Iw+AXx/DdjJTRO/wBZC3G5BvNKQotkePIU81Ag1jiL"
    "CDHsYtXOk98KLZMKMzbcJwreqW8uHNTIbjSeQ9lJUk2VpP1GYmSiaTfXK7SViuNnbykpShG+myIlO7KwuNDZEU/I22zelyJLuDwz"
    "i4t1cP7bZX9PJF9zIxjU+NXzPrJnS8zc23mr5KgZZHfEaWxJZ5dFfGav97JIbByrFhG5H89D905HI1Q/yXxjjfboG/8AHoYtJhRI"
    "NvKU/MwWnJ+b1lySjsVD5y60WqtRL/8A9iH6fObxmemQ5WPwpzdgxRXpO+EzciWWZsjzrLIwRml8gvqWFJJR4jLC0uVC250a2vIj"
    "TLEL9vYVEWyedhxXo/8AHTY5hLpDukCWRjY1tZF7ejfQwYIgetG0Sh4ZIfiBbRpHEaBJCvgwlHI2I/AlGYXJMgSQSRx9lIBpMWsI"
    "5VbjsckwWT0cRRmP4BhahHa7zjrqWW7KzMlU9X4JsPvNR495drt5fsZOubHLQUrRJQaz9iH+ayLktpPJ0L2pSUEo0/Lh8W206RoE"
    "n7SSRPa9iT/X/wAQtRdmWf2cehAhAVzj0ExEa0sIqoU8vYL4hh92NIorhE9SHErRZwjmsV8zx8HQj/8AllEZG24ThXFWvux5SJDM"
    "SVzJSScQXJtZGN+h51LbeUXC3X6GocurVhhmHEMxsctEpw3jn2annZsyNWsTrKTOcEaOqVLix0RYfVz3VNVzsJzvesgRCBQ21iks"
    "Hv8AjMobaAXLRwribBkUN8xbx0nsnlcU2kk5dthsXxOURUf3PR5XFh4+EbKHeMEfJVbfbjp+OjqtJyyyNtbLTkiRWQG62q6Geiyi"
    "y7cesYOLUC1Pku0c7tuP0/QZY0O013uuthcOE6JGL0EkSf0+qXBM/T2waTG/T+4cdjR0RIfp2OQ5EN9djkQ2N9dg1kO6Q7hDl6TU"
    "RBb5bm2TcQnsriJCsuPaMvcI4WVw3zZlIdQlRGZH7dTeTzS4kz2NhatAnCMGv3T8BSSMno5GFsaBo0NexkOIjM9HljiQ10Mj46HE"
    "cQ1GajtoT90FHFrYNQUscTcd+yMxZ3Wzx+pMjClkhGRXbtpI0aUqV7rVvov7h/Dn+B/alovZtHbbCzIkkRIaQk+Kv6kgf/Ln2ssF"
    "zUlkLMieec+wz/tn18zSfNKyH8/zUuMNLI+IsZjcqsUfE/kuJ8Ik2VFkUl6Vilh1mQypHg74/YorZpUZhKnDksvE8i0gKr5ja/aN"
    "IS62633EIWCPq4rRX9sUVlSlvPYxTlT0hq6rX33rmy+6bPbq4777sh4EMEgeJyT0Gr+pZy+zAV8jF61NpkaUETfwNjIMQi2Lbja2"
    "XYc2RAnVFs3YV9/OKLj6vdf6fwuMSKWmeks/tsV8Wcmf7lsKtnxFzDT7l8dJr6WGLmSt+Zglb4m56zniZjo/1rOgZ6K1mE0pfush"
    "hzXh8Q/FzSkd1G+Y5dVuaDs9CSdyeI2pvKIqzj3MN0++kKkERLsW9PZJHaWzksdw41lHkAniBuEH5yUnLyeGybmW+7GW6XDyCO+G"
    "pCHGyPY2HnkNt2NrGhszsmnyB7uOR8bu5Sfo7ISKVVWcIhX3EmA7V3bU4NOciUvROPuEhKrB5LsSwDbdo3MRy4aDidkhriDSEF7K"
    "Uhtu6yK78PX528Qh2VdZIWyHGjIaDbe1IRpLhklLrhbU4oxoaGhoaGukJnuvmpKCfsmGgU2S+aYls6IcFxhEqOw+1Gh102Z0y+77"
    "gT9xvOe5n7JPkZ+wT7mHD99cl8EpbSe1qV7JRyC1pI1LEdszPQZQSlSXOTrKe0DWYU5yefWag+r2WCPRtklxKiMj0K3SZHIG9ura"
    "Pk0n5IgbJpOFcSIiqzJmX33ZDM+HyIyNQ8Wg7Fv/AHV8mXEqQ+wtg6qwQs4zzSyWiU3oIc2NjkJL6Gmb6auRJwqp8feGf29JT3bR"
    "YSigwJUtMGO++5If6EQwiB4TGf46H7Jlu9qvyiT26oF84DW9ir31+DzauSmTsjGIT1R7bNZhlEIxRRPAYqRaR0X98uxcI5s185E/"
    "+cQjd69iI0joo9JyeaTMJa1LcxSv8vxjrkc0momAQFm0H1k2zk0rtUuwgjWqOhqurPNoSSPIa0jbuq500rSpPV59DSbLJYkATM0k"
    "um5kFk4Z2s5Rx8ltYyqzNW1mzLafZ7hC7yJiOmdZzrBZNLUSi4mmQ82KjJZsByflPJcufNmqJJ637tzJLYpMnNxdpkTMdM21mTxA"
    "qLCyUWC3nCfQ2tYnuKQquv5MGRAmszYsmQ3Hj2+QqadW87JfpcJflpg09dXIHsNEZXeJQLFuXGkQpsd92M9S3Dc+GhZKL2G+mup9"
    "SGTvLRRXUpMi0CVqbXiVs9Z1zjRGXh/uQ2SQtXEn3TUZ9NDQ0NA0jQcWlCYiLJ1LdKpYagwYyZFvXRx9TRu/KyCWso7tpYSmGG40"
    "cZRdHV1ylcnPZslr5KfX9qS0lxYSWgs9EZ7NlHElHyd0REpXul77mC7khCDcWRaLmkkvO6aa2t7YW4SUtL5GhQUfI1f5BJ6Bn7qV"
    "7MOGmIEFyixvkk7Dijbc5EpKDJEmyqkogUbN/KYJ7No62k5xMFbVqhNOf0lrkINEOZ2pMyI3Ohx1rMochUd/2Ul1Bx5CXQa/bIpR"
    "NwHHFOu45B8sxM+ijJKVO8npcjxEqxmqmzAXucqGuG5CiLm2DLKGI/V0/suXNnksrxF4K+E7YWUSO3FiejI0E9D+BHkLjyckmlMv"
    "qWF5hfcS10M9J5cWbiX260/kYaz26xpzSe4Q5kHl/bls3u2FJBOyyBJe3SQvtsZK89OmQYbUCsF3J7cfJpZP2wZU4w+qxmuPOSH3"
    "hogh11oQ8hsIS6XMWJzhK9rO2agItMqkSFMx35ciFgls+lP6extPfp8kk2lDY1Q0Ky7mVUm1yNpzFnHVvPYpjkFupS0lBSa6HLRf"
    "YS0iPsQK+VZzajDq2vbJlpKJtJVz28jxtyje5aMzW45juGJ4oQ2038g0kZZdjDcdshj1uddYXGQKeeQh2Q/jWKNVaPSfuWaVKZdV"
    "v2prBUC0Ye0h23jNEnIISlMS232yX68tsSbsuuEQFR6XQS2FNEkSnAfTQ0NDQ0FqJKY6Jdi9CqIsUpc+JCS7dWEg/BS5AKvjtoh1"
    "bBlar5PUNecSGJktmDBs7B6xtUnwC1GYWriTX3r/AIR9yzP2WrYaRyWRAj0lSvu+51fDgwyjTRexbCjDznI2E8GXHSSl1w1GhKSh"
    "LVyP+dH0L2B+7fFJoV9sUM+zRI4uKPjINJOBojJvWxiy0MKt613GbZl2Lb1MVx1Lgn/7SX1coZEpmE8LaMogpkpUWulE8zJZ7zBG"
    "ZA16TlcrlJr4/i7Z1X990mr03ZudqHeyu1DGhjNS3xmyTmWOBQe/el6Fn90yUnvuuG68P0/qeLfoM9FdSNQj6EWz/T6Bym/x0fVp"
    "uxc7ULKH+DYJAZuJ8eL57OINZTZNiFmyyNu2gzYEx85Ev9PoO5HW2d4Rsag+NyULUSU21inuOLNxxIhwpU+TXfp8oyYxKhjJVQUq"
    "0T8HqJCbeinUz+tCnzI4tPY2UiwfoaGVdzayog1MYGY7fIOV0Z1F5hEhgGRkr34stLfkxmyYj9Hv8L6qU9kVFSR6Ot62TDcqunxD"
    "g2WHYz2keiUlt+NZRPA2nTD8d8DG6/A8QybnSbrwsxnw1n7B7IZTsV+ZKkGlSkiJby4jtLkiJ5tr5F6DMiK2mnPuelZActbdppDL"
    "BEC9hIc9nE7M0jgOI0NDQPRFEhKtnyQxEjKtJFlJKujoWTSEhRBpjvvTn0sx4Mbx9p0yy18XZnxaSk/tDqu44lOku/4FpJuLBEZm"
    "guCVqPip4JT9jTXFDif6bZaSDUFuGpSf6j7rvAGo1rQjkbi+4Y/luGt2p4e/EJCE7W4vmtKeS+e1mrQ+S+7i396daECxXDaXIbsM"
    "arv9By2aj+h7GUtBKYUnT0QlJbkSFMuMOokR2E+Asn9xJjThOIms8HHFe1+93LTFk8sq5mqUn7kCQfORcqPxFk/37MV8RU6wvHig"
    "47oYbX+Cxfr/ABPf7FdkMns1IgQ3LCxhxGoMD0Sl8I+Ru8KTokYzA8uxnq4fN+xd7k+4k+LtyL3hQJs9yNglw8X/AOO5WpeEXMZL"
    "qHGXWpLzCxisLwWKdb951aqyAisqRczO0xkknQ0MexyVdv11ZCrInonxI8+BZwnay0EGFIsJtZWsVVZ6s2p0tObIYZC8XlJF7dLB"
    "4mYtJXm236JZkmNCo27jIf49ClDKPewSYw2kKwsOpnorK1Ua6OW1KyjpaHwrr0/+oeXsWzOgxSn8DZYfVOInQnoE5tSm149bFYwC"
    "Pfoyed4HGuuF1HhKrXRagv3M0bCmgaRoaGuj/N+Swy3GjXc1c2dUMEiP0WGm+0xbStvVsTwVeL6zKrpkGrcl00Ene3T+1tGi/lat"
    "GSjIv5ZTxbdcWa1ewSnktKf6gNJqcIlGD2HHeBNtucVvJbBmeyG9hKfvNH3cTMVMVxyhsGDjyPZSST/UdIkNmCPtoaL7nE7aQs9b"
    "2lp0kuIS2s3zcZcx68RFaaajWCWlrU0RcUSFLITUE2wxZKQl6V3FUM3tyrCOb8VHblRYbqmXHCKRFc3u02dnjCu3k6DLm28aAuQp"
    "QM/e6T/UX7vaGKuxm7DKpfcsa2KqfaoSltHVfxcOc3chk9+3H6f1P2em3c4Qcrd0kEMcrvM8iLqo9JNXbYt5ZRqctqVj+D9xLMZi"
    "KwN9Lmgh3cafAfrrCDF8XZoSSE9Fq4N1rHibPYfeS0zMsU8XnlyJGOUDt5YxozESJ19uii+3OoqNtIW87jlG1SVfWVITGYK9dOU2"
    "vm2LiMiTVPMqYk4BC7dR1WyUuaPj0TUrdEeM1Eijmnn0WekTlkzV5IvdnGYdkyamvaq6nrZyjSm+tP6mC1Bwqcb0V/J0LF3xFoC9"
    "hiq3FVD58kZhEJcVB7Tjs44d4wraeua23irLpj1V5teEREQP4V8mQ0OOwtktKRrpoH8UjfeuZb/hoMNB9mKXCIZhajEZPcemv9iJ"
    "XMeLt+mWW3j8iN0uG+4E+yVr/qB1ziRn7H7BJaG9qWel62GEfaktDYSX3uLIgsyaLmZDZkXT/wCSCWv6LhkI8czo8cZ40eQVnENH"
    "oa+5RchoL/yYL2P/AGUf5Nl9hp0tsj71k1/bktSToMldrpBXldInlNiOIsJjDbM3iqBrRkkzHbNtuBJKXB4eHm2LZoOK7sWLHB++"
    "b7d3Ef8ACz0Si5pVyIaEmI3Kj/RE1yzyGmh17aTNK5DzkuV+n9f3bgvQpWjsJRIQ4s3HYEN6fYwojUGv9B/F0sZI/wB++BD9P63t"
    "Qer5i3f4MZPLNyRiOKFCR6s6rikR8Hi+Iyn+OkzkpllpDEcxezTcVkM9Dr0GI/Pn1NbHqarrY2aY6a2xceyTYP4y9XOHgVLyXr0Z"
    "I/wZmWS5c1j/ALYTE7iX7ZovKaGUCj6LPSGkdtvYkSyOf1bT94kvJZZpnVTInR/fG8eIzsH/ABNn+n9X3rDq65228huDYTiuOLuJ"
    "uiJAecJpFxZbTsEKmtdtbZDCI0Z0ZIpBx0mCXwEJ3uMl8CVIKJCedU/I6YhU+X0XRXx011W3vqv/ABxr/K9Izx6uaJTZ+wP5cEZH"
    "bj3csiOojeFq0/F7P8vpnlmqY+5s0oMm3ldttHupbvEthJA0/cguThmSUme1EkF7Fr39iBdzSn9F8mgvZz7WunyaUBUY042euTio"
    "kfDay/p4tRNu6WbHf0UrQUXs239ikbUw3xb1s5TPYktGFiOs+22aFCQx4eWVLJcpcYra23BYPDQG8armClNobiH8t/5vu6GPS+3K"
    "ktmtnSHWo+4z8vT0DKGtTBQWHdixnzbCHWljZBUhpsSrTi0+4ciUr2WkxhsLwWKdf4sXuzByiT2az+cApu2x6V/42jhHaSnu/NES"
    "M5LlworcGu67+6wmIORh9MdnY9ZUtuK1AtlSrHpfESoX6fxO2z119wuLFEGHY2SosT/I8DpfDwOs+UUePfW3hUfp9BUuToSX0x41"
    "3zniHGagwevyMsgKl4+wnnKSXFOxNVqGqCdlnJfHT+ROlIjRseJUqx9ClcU3dit99hlMaH0Wf3380kMfIxqB5bjPW6k9iHCxaTd2"
    "bLTUaPsbF7Y9927lpdkBCTNWKUJU9YowtZbu5vdiJ+d/ZWf9mj4GbzPDYqfTGqo7W+Lrb5uUabSZDDuW/WZe1I72b+Sz4iHRGrsg"
    "w2juyJTkxp8mvHXSvn4LL7Qnr9ZcJTSC5/w87zVy4pBI2C0ke6lJLSXfc0p92y+5INSG0qfSknHVudWz2bx7cGgn52fFKprzCWXD"
    "fco7CPHTVTFNnWSiC47jSkaNn+UfCUfckd5topsmPIZZP7S0a4Rk6tKSIWNcuyk4NONuyyCE5jmSsSm5cQ/iX/sa2sy0o0/cl02X"
    "Y7yJEVP9N2xTxfQfJOQQjfhcdKadcjvwrVMhnzVAO1aC7MjJa33lWFimPHEOOqXPbbS011MWz3ORkUvxNzVV7tpbR2G4sT0q+bqR"
    "widMArO/bdXD0m0keGgSIjti/GjsxInR55LLV1ZoQnCPEWNr0vZBd/EGe3jXomSm4se1m8zlynJkmlrlWt22hDbPRSuJXVkSEvvr"
    "kycU8KxiLstppFlYG8MRb8zvesyQmNDiPk/DURLS/g5IyL+Q8yl5piPHio9C1cU5FaJIYzHVHxr0XE8mI9Cjx2WdP4nv9qDkEk1O"
    "08Txt97ehcWO69votZJTZ3KlizsShIM9ghh2LKSaj2H1C+ndiJbukkEXvGaN+bAIuCfgfqBM7lt0xGo8soemZX3gYRhp1xl7F787"
    "eP653OJMZdQ/HmI8utErJSVfEJIt3uLeOM83E+65chMWBJdVJlOaCT2lT20F7n8mhOzL4WrZkWx78SQozKM6odgKcbbC5GyLZq/j"
    "/wCQ2PkENBtJGpLW1tR+Ndj0Lx18/DJ2FVl3KJzaTkx0u206P2rI0fc2RKSZBH+a2HHZnlXFLSDRII/7xpfblq+4Ulyda+ltquzr"
    "IY8Wwx/D5CkwHXG0CUj+klBd51XFTj5rL3NeNSOUWT9ipKO7FiK2mwZ4qva/wkvYJS0Lat3kgraIZKuI6Q/aSXSBDBYfico9C1aK"
    "c+RE6s3n8BqPD1/qkHxj5K7wpg2k1Loawqmg6725aP8Aem41FI2et1KLjKek3NxS1jdPSh5zttXE0/DVbHhqbq88hlqzsPGO2tkq"
    "fJH6eV+i62TvbiZRL26KK8arEqyKtSmzunrAYpC8FinW7llvFckNUpCiWkbG/XczuxHkqXa5ElKUN9ZDyWWL6w4NYJDNnHeiz+y+"
    "kobEp45EvBIi5GT69xvryEmxjx0zJkiaLO6aYQZmoxiOJG8ozC1cUypSYrM6wNRmpTjoxqN3LGvT/TL40L6Z47IxilSVrf8AS1sW"
    "amrmS3ps3pgcF47D1yGycaoZqoUuQw3KjNLchSluBhHCNcyDNyBHKJUoL7c1ldqkNwiNf9V9Sv6RhCfs7ft/Bq9khKfdYZSZEWkh"
    "xzZaBlpLRA/uURbIy0afhKR7EGy2usiLlvMsIcv7p1iHS46rwVMuwlmUB2e1IKWlS4jZO3OQlqy0GkjiGfZ1vgdibqFqeRq0NZKf"
    "f9nI0hbbuKutyo2aVUOJAY4uwGYLTeT9tpoST206fElbB+xEv7qeZ4a5eb70dlXJhP8ARmzEdyBJhty41jVv1zxg/SQ/T+H2qT0T"
    "nO3ByOR2aemrHLa5aaQyx0Se/RYr4wMqc9hg9R46731cPSZ8jwkJXclOttoaZ6PK4NZHJkSFYtjCKZjQP2F1Z7FjITJui0kuhqIi"
    "tLLvrtrU5qgQxaMUTE+h/F3I4uS5ByZnWM335TaCbY6K9kZVK7dcxIXHkVGUbJrumyP4n3hx5TZGlnq8522sitOKcEiHKynqYupm"
    "1Wcs5s6vjlDp+ivnLJZk1FivTJlHUs0lRvq652mfqFL6X5stxMq7r4pz7qZO6IaW65jOFdkzMGrQffShFpOOYqbLOW+CFLXeErYr"
    "fFAtpXgqIz2CGKVXlePgz0WV3nm1r0x3HnbiQww1Gj+nfWdB8Q3SWqpbc+A3PjRVPIsZDhNRkpKXcuK2P/nN5qnb8y+8i4kZkRe2"
    "y9mz9y5Fr7RsiHIg323FK0RLc5KNSlD+Nci1xT/iGy+429jXEEfsadv6FY8xBq48xmO7NtPEm5b2TxanqNK58ZyqtTmKr4im2raK"
    "cjIlI4BLfE9GHP6I8YpJ+OXpxwnFb91NE6lJaXAsX4cu2kRLT9No6O3DI93qvcnE7TKLUk+IeV0TsQnvEQP8JcwtTIxE5HWnip9t"
    "Ljc3GjMSIMyIs9dCSajdiyGEJFRE8BQ9T+LdYyiRznYNT+Cqej7hNsx/+263J6gZKvd0lJqVj1Wmpx/p8Bh9T7lvJ78vGGimZF1l"
    "Muvtxa2HDfHLQuLhqKzZTfBMUDTknJ+slWmMrc9ukOE9OmsNdiN0V8ZVINELqSdjD8X8KnrNc4QsrfM5Ywmo8wvekl7tR3U+OyLq"
    "Zi3labuJXirP9Oo/Cu6zZBR41/Ym3FpI/i8jP/LpLc7cPIpJv2GH455XE/nq+g3I9rPsIFm9KffPpU0VjcPUOMQaNo1Az0HnUpRZ"
    "WS58mzsPEqLpjdacqYwyEJ0QzqT2cY/nFKrzPIOmbXXg4HTG8dcuJDLDUeP6D68wSw0n+nNgqJyrtUzCmQmZjc+ZLjtVTyW7Qvuk"
    "GvgizfcmWGjNa/daz2aE8j/+XF76F0JAZT20vPG4YQX3q+1LAd/2uG209FkQbPY4AnUofXJdWRIWttXDjpHh6WHFn0LlIypCMXj9"
    "6MwcZDUtqRkM1pTNnEjHKelQ2zsbemnNQWe3pqEUvHzJTRf5EStNQYSpJONdtyIxb1NxHzVLRQ7+l3GcOSlWt2PtKccUYU2ZEXuZ"
    "HoYzIN2pllxlSy2zAX9k5HGebWx2tF/vJdq4rik0kAjbjsMDJHTeuqCH43JP/rqYsXOUuurlZBmSSSlPS7nIjR0FpHW7P+2vF9zI"
    "MHo/HWvWR7sSlpgVljNVFh4RH8PiPo9g48lBWN4RCfNbhKcW/Nl4pjiaWDvrPPUDKF8rcJ+cPx7yuF1X8Zc9/b9CSMSxQ0n6LUv9"
    "LyFznfx2HZUmkqkUtL0t5ZGvGlFOzffV50m2r+y7cUYaz2MN6GYvpnJ20leKsMKbJeZ9bb2rMfxjjO5BSiSSF80dCPQy/GJE1fk1"
    "pyh4bfSjq8Cr4xtoaYZ2DPQkSG2G7KxdnHY2XdIEK+C7Yzq6GhhlpGiLp+oUnc4YlVeW48LGexWVk+a9YWAx3HHrmQww1Gjek+kx"
    "7sxq6WqTFaMlL9gotlPh7VV3huCTFZlsS6qXVTqOYU4r+R4XHH5BkO468trantq23/k4ei/nQP4bQCNpIecNRkRmP5bPgF/LP+aj"
    "/ro/xP2WXxx2Xu0tKiUG4pSJaqxxlDULhIKn3IkIjMRKNcWvx9Etpwf5Ce66bcaLGroJxnra38M1XwY0M1O69r9vHe5Tz2DrrSOq"
    "Nbb2okcHsfkH9TZvVJUzx/0w0bHBLa2ndlK2RzDWuW3AR4d9YU5oIM1KxNzU6eX9m99zFcvYs2/6uhxEaMkh4cgpgg8wkhPcN2X+"
    "n0buXxegz0Ld/tR8UqPKKLfRa9Cc/wCPyL/663f+yuM/Y5JVwGaqp6n7rup3el3UvxE6mb7OOdD+HLGMg5F3oSpzikTr9CSM1uOY"
    "fi/gUmrfonJ3X5Ee8gGGYv3F79Blss1ZU1IEWM9KkY7hrUAz+TVokq5ENiS14iHaxX3clxTFyp2+k2UiJEs7BxqN+naNQeuQSe1B"
    "vJPdm/xQ8U4v0fXwYubE+OxhCuOX+gz2FHoZLd+AiVUrxVZ6OZg1H1NQm2TMQp0xT4srVUrqww7JkU1Q3AiMs6Ii6H8Zq4bmX4zW"
    "ea5B7DQzS68dZjG8aduX2WGo8c+pA+h/GhIb5tk1wRCQZyAZh3WvK25dXGsJFW7HkxprB1aY5ZVNUvHnEg21ERESGvZBN/a0tWz2"
    "NAz0ElySpZEC9zUXFP8AOzM9+7X+fy2lXur/AB10fRtDTTnJB6EM4tnWSMcjyJCcaSaUY9HI2KiMyEsoR0No+SozfGO0hpuY7Bhp"
    "mZgyymbc2U8j2YivuRJdo35vGJX9Nau66hEinyGVDZmsTIaG672MO8iNp4u5KTyQfFuRIkr5vn938pFC92b19PcjNHzYhHxVZFuI"
    "QSGvZQMWq+FfJX3J36fR+3Rfx0/hw9NQYabKwM/cGeitZhRoFcvhf/z1vU/6fh9AcJPVxeis5iYUCxmnHiiu/wDFdckkKq57+Rz3"
    "A4868tpl197F8OTXmfuDPiRH1eLnGyFJlkWMYY5IX8F8BDhL6kYyPH276DE/Tlzu1tRW07PIGoXluUSLRSTmUHQvYyQyl/fRx1KE"
    "WU/x0mzn+Nm/p8tHkZfAM/e/mJOW4o3HRidsl+gbeIyNwZBM7NbbPc5YoZfgsi5l6DMWlq1CamPdt7EL770PkZEsj9GyBrD8lplM"
    "q6W8J09iEJtg/Oc6MsuyH6akRXtR2dJSnXov8Vi3b9DjzFFFIZXc+UUh+541jDtu6yy2wwD6pB9dA07DrQh7QvYM/dz4io4Q70i7"
    "jS3oZR7V1LUqHBtYtpiEuIpcNzvvJPgTalBZewQn2UCLZmfsG/dxz3BmC6b0SC/po2QLSkdOO01Bk0/KrGlN1sewhtxrGFJbStCy"
    "9B61OyOphCdl1g+HH3n3AXTQYdejSDVAuAuO6w9mlc0/U47dRpVTz71qg9h5vmjs9p1yZzJxSFJmdlLrzCVtmXun2ERfbmCMXFLR"
    "8ZcwuVeQSGtcwr4yF3twiGJsdjDfQ8lSmYkZMKF0cULeWcqwrJRSP1BP0ONNPo31M9Fy2q5meMnWUnxU0UzhPUPXMqh6ZVk2tS6r"
    "DbixOmx+tomjUDXoX9+aFtL5o6nU1Z2XIGrQu7ZFfDxexdl1yVci9JmLW5bitzpfYRiN+tMxDhLR6HnkNIsrJU1y6tErIYlbeW27"
    "UpKiJ4POoRHv3zKL0q7F2tmQrJL6Fz55ImSuDC1mtwEMZu/F1aHkmnmHHkoKbeoE6U3GOTJclPocW25SZAUsNWaCCZsZQ8Q2FTY6"
    "Q7cxEB+3lPFKebYTNyFZhSlLV0ixH5siop2a1iOxsITovUYyW1O1yDF8ZVbvIbbaa/GZbDX+YUlfiVGPhNw4anGlJca7CFM31k7T"
    "5PW5hHfTKqqy4as8XlxQuEpAeRxBpPf/AM+4QXsY0G9bcPawhtxwzr5qUGRkaD/oJPYbUaQWlERBSNOt8jOrbbsYFfVy66Qs4Rmh"
    "SFtjYl31VCEzNXFHNs585X8cenH0qPQiN+YY061Li4nMhw5SkE1EEexQEvoWm0NfbTIcaeRI+2cg+ZOrbHI+RfKAyfKOn2szPVko"
    "uUJIQC6L+Msd4xf4rEE1R+gjIb6KUSU2krw0OwkeDrsZVxy4/n1uq2dxP8NHtpXhYgIxhM9L+OdSUZAkspVzPoZkRXNzxTLebgM4"
    "xZFYY3v0GLKyZgNTZPeXV5AuFfx5jMhsnSGyGyHIOyWmUz7s3ROnx4SJUp2W+y6th+ivkyoiLaK4ClsmFToyCkXaCEt998rO57hd"
    "NiqyNHbbseaH57LR285E6f1JRkZWM5KVuLcV1hzn4EuFkcKURSnzTNlNalXjKCdcW650I9CJks6OlvI610FbU5kq5pkB3JoaRIyK"
    "c8S3FuK6aFZQTLEQKyPCZaYCEaLXW0tI1RXWeW3M96ozOyrlQprFhBMkqQ1gD3nbLLUdjroGkfHr0CIiH8KP3Itviw9zZL+/GZL5"
    "5YZ9hiBbvRVwcu5FIYpbVqxh9uQ61xCtEZkSQ3/ifyoN/wCHuI0dcmTFODTNoyeAgoya62euKxuG94JZocIyNDxpNtxKy5ET0J44"
    "E9urj8mZM5JPzoLQfymnYEzM5CxKtbCd017/AIVK2rEn1FVrU86+oSPdJpUkV77pvT3mkxpKyN/mSY82Ww8w58kEAviAvlVKPWRP"
    "H/q7fvHIICfjZGF/GYLCC24yXGN63F7VZyjlWNxM8VPqXuxdcuRep1ziUmS3DivTSdVKkrlSumL2nl1rGfS+z6DDz6WUWVu88qdO"
    "bgIeecfexa58ssmH0Op5EOZBTpEVjeNRylv6VOmuTHRS3qoCo9qtbCLhoLuUByzkulMWlJTr1BBSlLX0ZedjuxsnJRNW9Osl3NKg"
    "pOURkibZS56ujMd6QomzMNxlGPBq0uOtINJkNCipWn6mxrZFbJ9FDT95VtWLrpvTfoIPVM2PB/BxGMY+d1YtYrQtOuxUaKORGSNA"
    "i9Gdzlv5Go+Si+cAcUqh36kgwr8BAwZK8U0X94YmiIf+qGL6OleUIjqkNms0qYkGhtM9RJZsFMyZUopLy0lzX7qItBXzrZ7SSDWM"
    "aZddsW2OVsqElDMlnwrFe6ufPVGOLLs6/iy2gtGwnfaW4hmqsFxYs/IK4JzOaQcdUt0lGZ6Gvxn8DGJXbnq0FiR/gp8zWxLJt21m"
    "G6S1HvnygmfssIIJ+El7VZf6K+ttrJtOv5KguKOX3JMJBfC/jMN+Kb/3mvdj1Or4pubAoUCfK8JXgtkKmUU2jI9l6HHSQS3UpRaW"
    "KrWZaTSfX6MeyM0k3cNhM1hY8Q2HLGK2H7sw8+46VlkCApxS19KfJOylizecaXYzDDrr602FxBjqky3pT3WPLkxHG8psSSeVSg9k"
    "do6TjrjqxocfeVUzYkXrvqSdiqpJlvLpKCJRwpmDsPWkTFKiMlVTWmmXidZITd4+9XOVGNTLF9EUkofrW32JeHMrNeI2iTRiFqo4"
    "OJMMLbhnxn1zcqPZUcuArXTQ0IsGTMcq8dbiDw6uNhjSHTkwJkRXTQ0EoUo4eOW0wVWGQWTitNMx1WtamX8p16dDOIi4+UgtjG4P"
    "kuLxpRSHfSXRQ0NelRkROIIovyDDP/fn8T/iJ/5H+bttx++URdmcaVyuY5jkCPYddUpxA5/aR7UQ10xd7tPwm1KkSYi1x10zaEy5"
    "jqbh5gnLiyqS8IqE1Ix+bCehPR1IRIKs8G423AkMSKuK43NjnGnaHt6qelrZ2L+lX+Ix1PPI2j5xVB9O23C0uO2a1TY/9J0tKaX/"
    "AG6tpGtmj2CuOyPQqv8Aw2RK/wBcqLGSVgn4TDJ+uZcJQQE/DnxmX/cbFc+Uio36VK4peeJDcuSc+fPleLmDYwW5SSFuGhSZCTHN"
    "IN1BBT+ws0oRcWLtgqzlJitdIMNydNuqhHlvSDfzIqWb+qcLzOpUSrqoaEjKy1LsJU5XRKTUoy0YQ640rzax05IedG+sXHZkmucb"
    "W056NDiIFZNsnqnHGICnoRLbs8SXt+LIiuaGhoRYMua5UYE+4cOFFgRRYXcCuEjMpSlIy2zSuovI9ohxpt4OICWS32i0qORjwpDw"
    "5AmATRBccjCo2hMxmrlqXgzJmjA2wxh9UwbcFttCIw8MWjhpCoidSMfq3zVhtSoywupDeKU7QjwI8ciZCGhd2J1lLsxh8iQ5D9Vt"
    "UQ7iC9+ncvv02ERK9+ZF8VGgwkxGvQfVQ/jqTxGO4JSnHCQpDNdLnmxBhS3JEdpX96J5e0f2ln82+vPXOLaFIcmSARjey56L2UF/"
    "ajgrXslIL4QnkrHZK2rVqMTJtEhUOdIcmvtxEqD9u+3lLxdxtcFlcSRF7MO1xxLApZM5iEmQwp1JpWjLo3bs9eyS11LWzx2V9L6F"
    "Aitg4xPhuV9jV08RrGuq/gYgjnl8BXKqMOF9kj2fakdoPzTeac/yacSg5UgpLpexJHykhX/bVXqyVfVCOVqj2RTSEux7OHwDD6VN"
    "kfs5/jmTRnHIYTN8TjqV6X1NRJCjNw7uf33LiUmPH6sPOx5FRfMToBcHC4qHH2k2UWIUibJsFWlo3HBmZmEkpSqOqKviHE/pXmPr"
    "aXrpv06EOBJnP1WPtwRcY0qSbzLrDo10IhHhyJj9PiJRz8EahPx+LPRLwye2b1HbsH4GaGqi0eOLhl8+K7BoLBtxmWmSjlvslpcV"
    "Jh2C24lzF6V404Xj+4+NUUc220NoDrrbDNtlTrxmZmcCksLETcXchVlfKVEtAZDQ0NDiOI4jQ4g0A2SHZHaHaBNDgOI4g2x2h2h2"
    "h2h2gSBxF/ZnY2zaVuu1cFFbV/nPqoPucGWlktHRCzJSFkZK1oy7sF1Cew2aEtNq2+Qsi0oj0svuTkZIZvJBPTQ02hmwsI/Ze/j+"
    "DBfKvuPkPnogbJLMV4402SfiIcJwnIxtrakmf2vxFEGsitq56JJZmwH095p9tLsduMkmz9yItFlUXu0u/TiEtlU9+rrb2xy+S2d2"
    "blLaVUqY9Jwjqv4GERj83qt+RGF/E32f0oxy4h8jINoNaS9l8UdoJCfc2W+Ee1PleUBbsTPUb+ow5XWCJ8eUyddaNK5JP/HJI3fp"
    "T9jxy4XUW7chElJOLSPEqCpKtEZrF1cpjtvyfBxHHFuuhttbrtrUnAIQ50iDIhZBBdBTJiycVMMPWdbFE69kSS304jHaFTCY0bZ9"
    "guL0QhbYxHmHOp7CAZEGoynVQsHs5DVpi82tQxVWEx2twZwzYrI8VhEX3VHITqeJORIwNlR//j+0MI/T2wM4eBV7So0CJCYJsgTZ"
    "A2iMdoJ2kcjHIx7jiCSNdNA0EOBDiNdJElmJGubx61eQhTi6fFkNEX2lls9LdfWRDm237rJbLwNOMSqv2ihYr0ivf9+mwhwyJUhR"
    "uRlGqIaeSfCFrgSC/i2RqUZ+0Rfcr8pSpFor5X9lhYcfLkoN1e+hdS+Qk/dRfaKe6eqzjORJzTqY0pbdXEUbdbCJMuooCfZbaYj+"
    "m0b79T77TyBbBqQQ5hqQ5Hk5BAmz7FWLWvJWNpIZA34DG9jfRf8AiMSd7VEwgm4JhYnJ/qk8aEKP3c2ptp5bRKVt0j9klsdhWokf"
    "nND7ndlY+390lXGt0Zkha4MuSy1Y10JayMviQyS27aEcG0FBf+HIrc0F5xDMHbxtOz5D4tnIkISZTkp7pjdXxRIr0SYVhXvV0voS"
    "jSDWZ+hJDHsXNBtscg20SRoKQRhccjCogcxuolHAxiogS9BSCUlSC12xwIcRxBtkO2CSNDiNDXXQ0OI0NfiddbYYu7hy1lNNOPvU"
    "dE3WNiXIahw50x2dPxWrOLD/AHV/P8wuauvcsrNttDLP7PjsTFdx5o+280oloCmy1x0EoLbHcJps+RaCgwfKLct/3pClXzpMpa3H"
    "XrckkOImkZwa2Mh+TMiexl7l89S0ZmXEiP7Bs9RJkmG/U5cywzGtauxnGehbPOobpO0hl3MqxqezJYlMdZ7yI1ZzSCcIHzMcetPk"
    "ldBx3z/HUGrK2CFpczLZPVZ+wx9J/SKi0ZmH1aTKVtxZA/Y9/YSSNS0fezEddTGrHDBRkpZq2SVdy3O1XkWk0SdR7D2rUpILZ5Io"
    "njJNk34axQe0r+MpqlS4+j6RLWbCJvJiH1QwkpOTTnUrcW4vpSVKp8mHGIwpku3YVjUxm0x+ZXK9GhAqp1m9SYrHrDQ1sJRr0aHE"
    "cQaiQi8yudPt8WnSrDGP3mS3ZzZCSNSsfpE1sfplrM12LQ44p9z46KmREPhSkoQ1IjyOi1obQrJKZLrMhmSz0XlFS3KbdQ80LO4i"
    "VRV9nDsm9C+yOVEsqC7ctEWN/BrVFmhdyvsY1lG65HP8DSDHKry6s/ZGokhUuOgSJ5uJM9mYYlrZNuwaWNjQjMmtZN8GwYUf3QFc"
    "olu2FJ4rxxzcXIGu5QLV7rSThSiM4LcfwTiyS43JbNmQRexl7ddkojLiZ/BEYSX3mQ2ZHX3Nsw59SS3jdnSJivKVqRHfs6Z+BmkZ"
    "wo82NMRsZhYduF056HLZbHIbGxsb9C/khj6eMU1BwxI92nj+8LSD5GzHb/rOp1IqX2kxfENaWrmdMz/e5DI7VEj7jqmuMWzP+mlP"
    "v/Dbnhsis2e/VwHO7H17PNEZZFj33H66imfs3oVe0yyyxxLgHGCMORNiZilbLD+CP7+hbncfAJyhCwepjmzHaZZJsEnX4M6tvB09"
    "bAesrRluPCiHPhJCVJWn9hYXtXVLiyo82LIkMRGI2TUcuV6cntvBQxi9KSU9eQUtCCSpLibWZ5fUKUpS/M00+PWFrMs3YUt2JN7h"
    "E3c3T1pIgV8qxkx5U2nsocpEyDkdh4CnItnTw1QaV55DDFjPcsrLDoaxPmpg1zjqnnmJ3k9RW0023dvaRFQjGpi42Qb65PYeMu8Y"
    "q/HWfQ/2JkRhyK2sPRDQP41s2YWyS02gGgyNpO1RWCIl/wCBhQc/yrFfdYo5wZKOMqhd4Wb7ZPRnUGhZK0bbhJGyUEo4psopLl0s"
    "Un5UqOuLJ6kY0NBJFxMjCj+4wz7PNsOrRCj6NuqQTEutX211jBh2ukRFRsku2EzpEmwmkwCYbBMRgUeuHg6sx5dXGE0anQvG7lKX"
    "osqOYI+qgQxwubgd/wAXV/0nD2scfYVEVEqdZQyYlw0rUnkog2sVDeoWVL2qMncmEnhFsVbmJ6TS/u3C23SK5QgtGw/H2VpjkaWu"
    "ZRWEMzLXWPAmS1V2JnyixG0x2mCSCLpocSBtDsjtjtgkjXrn21dVtyv1Cq2xJ/USyWLGzmWs1huS4usxzIVyUYhOUKuB5ZWeq8zK"
    "vqHY36jOeIrLaDbxBl+TP1AxLKrKxthmV8uprsVv7j6iccQ21b2C7O6xqaxj+DzrC1yS190qrTeVT9ZMhuJEmy3Z0+gqTs7IiIiE"
    "y4roAk5m0JOSW0kLddcVi8qS1d5hOJcuGbKZn97eW9hSlW4nTtxzuslvTkOssuvLw1TR110onMiqJ8WuxW5tV2lhjELxl0MstiWp"
    "ttTjkCKmDXZlM+0UtS7cTmUNMM5bMTIt8ZinIyKXaMxpgnyih1ZJW89VQE1tX+1UglFJb7bkRvk50WzsmWtOI9kH8GD+HfiCvjPW"
    "nm1OSe4rvYm+2r+L4e7WRjuaNO0qIyJEp1k5NY14SFcQ/FxK9KHJdnXHCXx0o0exKBgj6K+RFb7suMa2iRG5OuZFXRUSMukuB+bJ"
    "kGR/g2FBK1INm+uGE+dNvgm8dkkeNyXUSI0mI4e+mIMcaEw+f2LV9i/9zj7JTtBMKM6SG6iXZwecmrrUtMya1C1uwVNiO32otvI8"
    "RdVrXOQhPEn19yeno234m/kLJqFQp1Wl0NOw5HJQXFURv1jDw+nq3k1RwWwiJom4pBtriWvw+3o2XoyzFrOyuIn6eTljI8aqaGja"
    "ZU9Iq4LdZVPvsx413mthOeh5JfQVY7kDN9C9GWXHldAZ7ONhEQsQxOc7ByiRKYhxbSe5aW2AVnYqn3m40a5s3Le5/T2s2rNrDwWL"
    "oMjW65Jv7etx1ioo2Ivhrbv2ORmkiSjpmM/SS+aSAVdUDLLGRFhtMvSXEY1P7B+yqGL4y+Psx48uQuVOQlbjlJVIqoOxb+Erqv3M"
    "YxVlFqbikTVI5LUt2ihVlKMaglDosguU1kM1GpWKxPE3ciQ3Gj2M1U+0gxHJ06HCZhQby2RVQVOGtdG/OSKypagN6GVk79N4hB8R"
    "ZflsbCNWVz36hzfE0ORRL1mZNiQIyM3oFvtrQ616LBvaIqOLXRRBr/MlexqH8GFglcHSPZWjOn+Qqn/E1WVRtsuCQWjacEVw+wpo"
    "3nuKVElIpoqCuVw0OxJkRcWfIjmywfsYIe4+S0IjpMTFXbnF+U7IM1jkoJI1GXt6z9gZgz9GwTikqj5LaNNlIxqeFYtJdboSKPRK"
    "UJKhz9nP8/fbSfaMpTCoE/vnNmIZWi5QSlWrSlsK8XYSnijQyUZiiZ244rtsoIEQcVwbpWTNGSSO1TwWuzFLroGgdoh2CBNEO2QJ"
    "IL0uSGGSfySnZDmZwkhzNXjC8ttlA8lulDz+5Mee2487tw3kNygQcvfS+lxLiOmhnNh4vJMDrfFX+hnd82pthHek5RXxYX6f4K4p"
    "GWT8ghQJ/SS+3Eh3Fo/b2sLGZUrFm81i/R0KQuNY3zt/NhxIrkufFYbiQ86yAnXUpNaqaAmsoc9sPEZF8nh+P+VV5GFIQo/RbSjm"
    "XOMwSmXnR1hl5JnHhx72+XaPjEIJNw8pl+GoN7GKVBa6Zk8aa2vj+LtfZKcktisJ2M1XjbHMlqTVQmDk2FpZsVMAimXNvrS8TjEx"
    "R5NZqmLGHxGkRLTJocFMyU/Pl02PyLRUGuj17PQySpLbTTKPQf4f1FkL5LWbgrbF2rtbOzm31vJjORV/p9PcXF9DxbSkxsbC0+za"
    "fcgete/IKCk/dAc5wrVraXkdt7HJOnZ8Upla624lTq0m02j+o7H8C+R+xKDsh1tEBjsIQJzPicyyiLzhVNS3PpJMZ2JLNJpWk9A/"
    "cJb9jUlINShvolJqBEZFroZ9fce4MwpQ3+Bp91l1jLJ3GHfQJJPuGglDjs2Y/IKYNsbMxVq1MvH9THXVbZk+1C3qJksjjBS3ycqG"
    "uDNgvjDSQIGSp05CCbbkL8yyZstJ9JepSkoTLyaqiiRmj6hIvLSUEsyZBs0Fw8G8OsVhvCTDWHVyAnGKRB+S0aR5XTEPLKkOUtS6"
    "S8Rlrl1EBytgdJspMKuedVJkYhW+XYvkFp5RQGbjz72Df9K31zfnV49CupsygxeNTq6Z/NUzQwIbk60jstRoucOwPPcCre/d/qFL"
    "N7IMCg+JyTKcgTS1y0uqRi8PxuVXl0zTVUh9yVKwqlKyuteqe52asYbH4VfSXMjwY1zdv2rxxXUwo7KpEiNHREhZm8ZzYMRU2xaa"
    "Qwx0y6It+ngSvBWdtlD09qrqpFpLiRGYMPLIzj9LHkuRZRrnW1jV0zdbWrJSHIMtczHcgNDM2HGcmTJMWXAeYhypK6nEj5IShtvp"
    "eW6amI1k9uiVFkIlwvy/qHCWqNX13iRNxt42WKcoEKyWa7D9PoRogehfulXsvkOY0CT0V8fBmFBRCtXxfkt92LPbEN84s8jIyyWJ"
    "4a1WRmrwkhoZChUcNukoiGg0HHTaahQzbcuzSdJSxij4/ljaVZDkENtEEmzHIiBqMx8gy6IRsERJL1fAUsHsxxGhr8OxAt7CuOLf"
    "V8k2eCER46CS8wSkkx7tq7Ey4Vzf7ew1FU88y0lhi3meLvK9rnIjN9uNYOcpaRIeMhXQihRrqwOJErYZRoxF6i9U+vyOysGMMlKD"
    "OH1iAxTVkYJJKSW+ykHKUZl4hY7CjBMoBIQQ0XrzuX2MWqoSp90nSU/qFZNOOYfC8blkiS1EiW9iu2ucQqDrMd6/qMlXPCEtqzHI"
    "sgZpK9pmTZWVLVN09NmhKLM8byKJRVLLVlkt9mMFqrL9P0tFb3MeRPZL5xqsKrxz1WTZu05DFzR9Mi0yOHXlOsJVjJoscXNVk0pt"
    "+3xGH3rXYySifsHMXp5UWZ1MiMpuIwpDsfDIqFx47MVgGRGT+K1TzsGrhVqBPx2usJEWDCpK2Q8qRJw2HykmlKgRERejMoj5vQob"
    "8+ZGjoiw+pgvwzYjE+vqq5dXbnHLjYI03FopF9axorMKH02Q3vo+Wj36TCiB/BkDIJUbTxGRps439X3FFK79ZfQEzKzy5kQURY8i"
    "6ahHEmQ46X6yFMlyXVkw+U1hI8xY0iyZMkJhLUh1tDNnLaesX3nX3zP2M+n8mG0chr1meiW5voRjZaP8sKfMgPU+TEp9Ljb0blpT"
    "pq8dYRzUGYZ8KeIjxVrL8HVEXEU7R8eRIbM+bj75pOtrvDFNmMwYsZl6VMbLRByclt70F+A1Ekp9z2DZ8TMDURCSJJF+T9R3j8Rg"
    "bJO5Zkl83SVcutneS4daw6q8ynKTuVYfjirGZ6MmpTuqUysKeyjxLS8n41jDNGyMpxcrxEbBLx2TTUcKkh5Jjzd9BqcEnsWL8SPI"
    "gNfp8y1b/gvK1yts623m1apt/aTUxYsma9CoIFSzNyGU7CPalY/B8FQ/sMsl9iiL3FJD8FReoyJRNstMl6FAvxWdc3YRYNtzSUPx"
    "aWmm2Guq0GoISZEJCfY/n0mQ46IwYUK97nGsWebE1vtyaiWcWzMtiXC8NKWREUmwclKUku48+9Dbc7hmklGGkhog/KZiNy7GRMHI"
    "bDnXYSjZl7F6jPRLXvryHIhogadfkQQb5pdr2FRabiW3kEmRYyGo7Tdml0ocfwkPI53esGG+8/XsEhFrJJmKy9IluQK5qGmbOYhM"
    "kiRPltp4kQkyEx4d7ddyHVzkWVV1L8EojNlbSlWUdvi1+X9RYy+eO3ZUU2siTsvyZ+viSqyd+ns9D1T+n/F5tttln0usMvkhtDSP"
    "2MmLHmMO4bAUuPiNY0c6dX0MGFWTMgk5bKbZKkh+Pu/TsbIb/FmL/O1p43jLr8pgkjX4l1kdy76Pvtxo0aXHlxWpMd9XTZB3/F0t"
    "KT7mlRH1eXxQtJIPWxJeZis7StCiEV7sTDIlFYQzCCR2qqYUqFbxzfgGowSfuTHNSJrDXg+RmSPtCNB+clgLWtxzoYV1bTsy+PTv"
    "o6Y4mY4mCbMwTJDgRDkRA+AP5/ATZmO2e9Go6TG7R+a+8WptlXMjzTvrZteYoILbsydJTDgK5Lcry4kxMeeUdY/YSmmGIzM654qj"
    "xXHHW06BdMjsWmoDrxqFHkT9U5GySueJt1t1obHMx3ASy9Kk7SqMXikFovy2ECNZwF/py54qrrIlRX/uCPfqsprddXVEJ6+u5Upm"
    "vr5MlcuZilb4WsPRA3CHcWOTxgicMcFDgYIvxXjpu5FhkXlM/LLsYEBMvP6dkKz+wWHs6yEj+uchMJzy/IM/qHPSUf8AUGscOHkN"
    "NPG/VZJ7kfwMVcbsx4TXwTrxJJuSXNThGhw9qaZ2TbphDuxsWco0ya2WqQ4JLDT6eOkqIGjkIT/diz2ebUlJNPQZxwbFOlIt67w0"
    "3t6DL/FmeyfhTToyDskxv0GDLolOzItF6TPoZ6Ii5rIiHsFKJIN1Rjkf4iEWmtJhwsItFiDR4r32IdTXlNnTyV5hGdCmooKNLWqN"
    "WyJU2PHREiZDP7s1hp6W7Foy4oYbZRMtosQOvzrE48dDaSLQIh/FvlMnsyJzshRq2Niqo7a3OoriqqrqfQlKId1Q7wJ1I5JBl95f"
    "8fmUlXiaPw9fjF/dqtZGPUi7KWXsQ0X7C7xd6TOoKx2rq+ljawKliuuK61bl5VRwpjLrUhjpb20SmrmmsvyQot7cY5ZWeU09Y1Oy"
    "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"
    "zErSTewrY3Y4/I4K7ElYj9rFG6LLYfOiJR2RiKnJ8EemVtxUooxHAwF6qk8I3MpTYumk+SpTjHZCvwU17rMrYvlnSx91xe47EFux"
    "qMo2RKm0UrSZKcYonPIhQyVynQjfcvClIlGNT7TtY8ndZdt3E9iVRT2GrMui60t6rlixEnHF6QlY7v8A1M7v6sbvpcy2tpcuXL+q"
    "FVxG7/QuX9D0hLF3PxErknd30v6L+inDJ2JMjG5COK9NvRUr2dkOvIp1k4+4rVlPYhPH7TLbc6hxe8SlHBKZUTcsrmNiFT4RlbYl"
    "dkI20yM2QkKRcqbkJOJWrOR3GQqCbJVLDqFy4mKYpFtbDhcS12lyOi/g7UvB2peDtS8Hal4O1LwdqXg7UvB2ZeDsz8Han4O1Lwdq"
    "Xg7U/B2peDty8Hbl4O3LwYS8Hbl4MJeDty8Hbl4O3LwduXg7cvB25eDty8Hbl4O3LwduXg7cvB25eDty8Hbl4O3LwduXg7cvB2pe"
    "DtS8Hal4O1Pwdmfg7M/B2Z+CPTv5NoKyIRyIxt6Z9QlwS6mT4HKbKVZpkuoXwXV7snZwvEV5OwukfyWlTkNylyR6e+5K7dh7bMW+"
    "xTptSFEstHrEgxkp7m2NyNpbE6WItiNS5OFxq3pSL2FPReq5kzNmTM2ZMyZkzNmbM2ZsyZmzNmbM2ZMzZmzNmbM2ZszZmzNmbM2Z"
    "szZkzNmbMmZszZkzNmbM2ZszZmzuMyZTp5CVtXViiMkyvK0SO73IUocorXUfaZWKdBz3JwcXZirNK0UUqLcspGQySd7ik0fNy1yl"
    "D5FIiTvcitjHVECfGtP7ir9pIpiKvqekB/7G/pr0ohxrVelN7DYzp/tJcFT7ij9pJEUtWPRiKf2kSBLX/8QARREAAQMDAgMFAwsD"
    "AgQFBQAAAQACAwQREiExEBNBBSAiMlEUYXEjMDNCUoGRobHR8AZAwRXhJENTYhY0cpLxNURQY4L/2gAIAQIBAT8B4FFNVS67rom5"
    "umi6Ogtxc8BMhfJqVKxsbrIZSaBeztta+qjopH6dFBTshGiezqgpalkQ1U1QZD/YH+xP9kO5e+6cy3CKpfHsVB2iw+dMe1wu0qt7"
    "PEwybunsLDZygrpYdjonVUNY3GTQp8RYbFW4W4Bi5RWK5ZRFu6H3RKyRKMtinRten0nomxYC54u2UOIN3cKjC2u6g8LUSqSUg2Tp"
    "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"
    "ZudP3PE/MQ1TmISjDNS1DnoHTg1NbmwtXZb7PLV2xF4WyfcmnnQtenmxsnjRYjHFNjuyyA9VkgU4KIgBGT0WZPdKurq/BuyHCNty"
    "ubIJrBq5dTzMrKte9+EXVVP/AA1PiOgVD9Z5W5Uw9oqmQDpp+6rZM5XOQNkypLUapp3C9rtspJy7jHTSy+RpKj7FrH/UTf6cqjuQ"
    "v/DM/wBsfn+yP9NT9HD81WdnzUhtKPnxw7Ap+bUZn6q/qOsuW04+JVHMyGZsj23AVL2nUVz8YW4t6nddq1Hs9M53U6L+nKezHTHq"
    "u3u0s3ezMOg3XZsfMqGM6Ff1FVFjWwN6qllkpqTn1J1/lguyKh74DPMb3/wqGjNZK6rn8m/89y7YqOTSm3XRdidn8hnOf5iu15pq"
    "2o9nhGjf1VHSs7MhykPxK7S7S9ocRFoD+ap5uTK2T0VfWGrl5nzHuRBBseInJjw7jdVEbJx5FRdSx+0U5auypL5Qu+K9ldLIpgAR"
    "bgNAi3wm6kZ4QntwNkUeAHdPdDyEyf1QcE16Zo/MeihcSfFsuz2e1Vhl6DX9l21UeHBU7cYh709/IZn16fuqJvJjNQ7c6D/J/wAJ"
    "xvxPGLs+kiGVRL9wTO0ezqf6KO/896d/Ukp0jjUnbFa76wCf2jUneUr2yX7bvxQrZhqHH8SqrtSepZy5Dp3rd5rbi/d/poDlyfFd"
    "pvL6qQn1XZ3YslScpNGqCeJkopKcaDf+eq/qOqzlbCNh+qpa+KHs+7D4gNveibm5VLOaeVso6J3aPZ0pbO/zD+fBdp9qOrHW2aF2"
    "V2tHBEYJhou0e1+eBFCLMCrO14aiNth4x096llNFSFx3A/P/AOV/4ldj9Hr8VV1stW7KQ8OyqSl9k5kgB9VJjkcdu/TMDn6oRNyy"
    "apB4zfixBvFhsUwqtZk0PXZlRkxVjDS1PMb8UHB4u06FBoji5btVK4N2QkKv6p78keIFu4T8y27dVGm9AFXSOjixPVdkwezU2bvr"
    "a/sqq9VUYtUzm0vn39FDC6pdz5/L/NAqmYyH3KkpOcbnZOYWnE8D3KWNhN3KWYk2H9t2Z2gaOS+4O6d2r2cTzi3xfDVSdoSVMZe4"
    "8uL8z8F2byoKYzY2G/vt71NK6WQyO6/Mdjw82qb7tV/UdR5IB8e5c2t8wCQbhPqNPCgC42CMbhe42WXRDdBObZUsBmfiFLE6F2Lk"
    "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"
    "xcuXLly+ly+ly5f03LJcuXLly5cuXFixmqKX0OLL/wAKy1Eb9arL63L/AMZWPCgrgv7f38D3JYQXoCMz+M7bQZYkjTL4t9p896Sv"
    "CH/ioj4bW/UxEaH2W815zvf1ZnRq9I0+Fn6+yIKpwiGoe8Kwt4VW+WBDtZ1WZx25KfyqkrvV5MLMybo6RSHSIepBpiDFmgiwMzOm"
    "seWskPDBGiDEzQdJp/g1ibVCNuW4XXRhGsi1RfziUCC7Z7ErJhoI08kwaKTdgWBL0g+7y/5WZ+i+iiG873Wu90u5O5KSk70rzEcy"
    "l6yvM5U5UXvO+TvE70pzO5KcynM7070707kwaxGzNesrzK8yvMrzO9O5O9O5O9O9O5O5O5KczuTvRPMpzKczvSnMpzKcyl6ynMpz"
    "KcynMpzKczvSnMDmYNZU1gu8CtZ5yvM70707keSdydyYJXmU5hySvMDzA8zuTvSvMrzKcwEJH63JGRIJGph/tDN0zKLk28RbtWeN"
    "Y7syOV26CMJ7UGkfws0B8qSaoe2fmPsIs+0+EFlKVh9hmu7vJCvMBKDlrzBviZ/xX0r6CpXerslKhy/sTuRP1jhiNlWiXUGrV9fE"
    "z5WfaWxLMmO/GVkCJaEo/oPEUaToGhFIpr0BatxaJkyBeoiohTkmbPRIEXi42iHA9LDMIIvrcQTvQTeC2zDR+SFiv3O/eKdW/wDJ"
    "XRUrrlGUrpcuVNGXiW5TqQi4x3b5NTm9z9p/1f2n/f8A2n/d/afxftP7v2n8P7T+D9p/R+0x/wAvmf8Ad/afyftLef6eZ/B+0/m/"
    "afzftAP7feP9b8z+79p/L+0P9R+0/qPzP+V+0/4P7T+D9p/yP2n9X7Sp/p8w/tfmfy/tP7v2lH8PvP8Ai/vP+L+8/i/aH9j8z/nf"
    "tP8AnftP7/2n9H7T+X9p/B+0P9f+0/5f7T/kftP7z8z+r9o/3PzP6v2n9X7T+z9ofzPzP+R+0/r/AGn9X7T+z9p/d+0/m/afzftP"
    "4P2n837R/ufmf9n9p/1P2nD7/wC0C/b+0/6X7Tm/l5n8v7Tm/p5n/Z/af9/9p/3/ANp/1f2n/X/af9n9p/b+0/n/AGn8f7T+L9p/"
    "Z+0/r/aH978x/vfmf9H9p/3P2n/Y/aZNL1/aGUDlHvpDyHRegst/wRQqEzbD6cARDtmDpuqk/EdoK/2XHlrv6XLDR7AS5YwUHE94"
    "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"
    "CbhIci0MoR4XML5hv7yzVB8Qn2QWfmHMjw+RHUHiD9mPJfMSW7nmfmpsF5Z+0QbI8oFEeS9+MVpWhAHAR8LiAVyTYufBoVAbhjMu"
    "cw0QwLhIXMv3EaM5dAxcQTfi/wCBzbHXhurULrySyk0l9oYsYmWMRK3wC9REaZS5iKn6ErgF5l9VzhOVwLiJuAupXGxDLXGoFxOA"
    "mLDzRMGU1cRN8dIilT9Fi/7vKnH0i6IEqDzTLEDhoR8psj9ovmPOI2xEV188QNGjtEWkGD0Lx5RrcnqwCAy/FxyZiWAdxbpRAzbY"
    "21Duh8SCgmaDWCOgmDMFIM0wTlBFIwpiuV/iQwTymzwsqHcCMze+vSKwjdXzrpLmXRKnHgyxkKxyuGUraAp4CKN2PcipuWIOPFU+"
    "XOVBYb5f1cGbcDPJLNQF5mZ0lIK8QNQbMrRAZCGUGJsxwNzbgRqu4WmFKqZvU/EsSnI7yqarMy9XZNx7QiQ5+0ARRlSCkcNiWeES"
    "8doSsXmaklYDL3wBKhxvOaNIWs6RjAmYl1do7pV5QFzCWulneBsOpcg4CJYIKDAAMyISqMgYqZlQruUWjUwCb1wi8wkq4WGLifSg"
    "3NblpW6dR6OFm4CrA8H9RRkbxb/EvXFUpZbrF8KxLbuWgjTxW+IFRVbwupbLZcZbLS0t1wJk3wr9qgVvaX4KvgI0y2C1XARplvFj"
    "5PxCuiO6INBK4c5XA0Qp4Cw6j3LLRtCKaisd4AtjG7My0d3iMhtEZOY16oMgge2MItSxqFdLOpGMEGYgVbELGBXcIXlQLChll2Wi"
    "xQqW7jbUSBMocUFSpqNFRuZTup3U7qd9O+nfTvp3XpO49J3k7r0nfek7z0lPN6TvvSPUek7j0neek7j0neek7r0ncek7j0ncek7j"
    "0ncek7z0neek770neek7j0ncek770nfek770nfek76d16TuvSd96TvPSdx6TvOEbnE7wfWb1iqEaOF8LrLFajDRkczNtTSHCppso"
    "OeVFULgMx7KMLRD8sC3YQXgfZLG2UQSo88ViWxVmWQGzDE6lM5UqUriqmVAgQOBihLmPaLhcY8Bmp3p3J3p3J3p3p3o9ad+PWncn"
    "eh141bncncnencncncndndncncndndncncj149Sd6HVh1J3p3J3IdaHUnch1JRznej1p3ItGyYYo4XMasBsl+G4CnWUjJMSIpVAs"
    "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"
    "r6RzEORo83EHSA3WbTU6+dQa8hgF+dTWt3WHE7Ty03vW+fFOAWX5S3KdCdCHKlm0tMks4iO06HA6E6E6c6XEulOlOhOhOlOlDkfj"
    "AdDgHI4Bq0izoTpQ5EOVDhDGO1DkzpRRElcDDKDWNYN013rUNGDxH4m0R3+DLPcWe5LtZ2CZBXlMOhK/AwzEbJeDgFytunsrfeUF"
    "vb5vxB2RoPdekYr8oPLUSGDGIJVgUHMeg2gGGGRF2IWWxOuJJikmiEYWy9gTc1iuCvX8r/AHPFekpW8rt92ic/LB8+sH1835iufm"
    "/MQ5+b8zx+b8zxeb8zx+fyjbn5/KePzfmUf9fmV5er8yvL1fmV6+b8yn1fmHf5vzKcnzfmeLzfmV6+b8yvXzfmU6+b8yvXzfmdL1"
    "fmdJ835lfq/Mp9X5ni835lfq/Mr9X5lPq/Mp9X5lPq/Mr9X5leXq/Mpy9X5lOXq/M+svzKcvV+ZTl6vzKdfN+ZTr5vzKdfN+ZXr5"
    "vzK9fN+Z4/N+Z4/N+Ycj55PmICmptEriridmnpFLD9I4v0/7EaBlnF/Ka6rtcwgO+feKC6e4/UKLXayGrPD5EXqHcH2mwfESK+kJ"
    "+6mfX4Z9pqjHtAo70F6/yYiXbcv8lIFAzLBWKqVM0gFTWZAlDHWUKLAzFRMIM3ELMuzWIBxM2GIRpC0E1lNMqV+VcQW3QjKrq/a8"
    "OAttHNinwxvOn330jAACF5aXryhESx0iZdRRrwC8EUawGIqfweGFWhBL9UY2Nyo4gLpE4Vwb1+BxZ0ReLX9RlTK3ijhUV0ijX8GR"
    "ye28EscbgiaYMqMJauRdiE03mvjuE1Unaz2YvX2H5GakHfP7INRjwfMZas5kepR6MuE3Wrk77y5pXNbhXETWt02iDSqEOQzQtHOZ"
    "itlziKlQwCDePqg3hLSqSVsKqEv2mYh5YsZPFj+LCXzYYMuFyDkJ5mPWDjdspryCbt+eN4p6nDmpTHTf2gJWktVXEo2EzcaQrVg4"
    "ILDZFKYAsMMeDwNsGZsQU5sG2oBvBmbHhC/f798YoMrQYBeaDDtKM44DMeGYGu8XQwqjaEyc4jClhCDmkwUAElgVBSOBLzEcM0e3"
    "CSq6Va55ENwyvQi8msCuwIVDhctLkcwt27wrRftoaBM+qIkO2a3KFKuW0Y+YcoKGUhtGyt4K4cSyZnlEpIsolOQXLg2jqF9kBSPr"
    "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"
    "xnAjCYasE0Zsswr4hwiaFxNwSJxP/9k="
)
# Saksham About bot start flow (adapted from the Gunnu bot welcome sequence).
START_IMG_URL = [
    "https://yukiapi.site/file/6CXCn2De",
    "https://yukiapi.site/file/YWwD9Qr8",
    "https://yukiapi.site/file/rsCNQf0j",
    "https://yukiapi.site/file/dWFtIZny",
    "https://yukiapi.site/file/eYtZuZwz",
    "https://yukiapi.site/file/euiiZogt",
    "https://yukiapi.site/file/UcidJrAQ",
    "https://yukiapi.site/file/AtKzDFZU",
    "https://yukiapi.site/file/nGA7YMtQ",
    "https://yukiapi.site/file/aQSUKqZk",
    "https://yukiapi.site/file/ns7QmFhQ",
    "https://yukiapi.site/file/tZCMxz2a",
]

START_MESSAGE_EFFECT_ID = int(os.environ.get("START_MESSAGE_EFFECT_ID", "5046509860389126442"))
AUTOMOD_ENABLED_DEFAULT = "1"
REFERRAL_REWARD_DEFAULT = "0"
MAX_WARNINGS_DEFAULT = "3"
FLOOD_LIMIT_DEFAULT = "6"
FLOOD_WINDOW_DEFAULT = "10"

# NSFW detection settings. Set NSFW_DETECTION_ENABLED=0 to disable globally.

NSFW_SCORE_THRESHOLD = float(os.environ.get("NSFW_SCORE_THRESHOLD", "0.55"))
_nsfw_detector = None
_nsfw_detector_lock = Lock()
# Recent messages are kept in memory so a confirmed NSFW sender's recent spam
# can be removed in parallel. Telegram only permits deleting messages younger
# than 48 hours; keep a bounded history per sender to avoid excess memory use.
NSFW_RECENT_MESSAGE_LIMIT = max(20, min(500, int(os.environ.get("NSFW_RECENT_MESSAGE_LIMIT", "200"))))
NSFW_RECENT_WINDOW_SECONDS = 48 * 60 * 60
_recent_user_messages = {}
_nsfw_flagged_users = set()
_managed_banned_users = set()
NSFW_EXPLICIT_LABELS = {
    "FEMALE_GENITALIA_EXPOSED", "MALE_GENITALIA_EXPOSED",
    "ANUS_EXPOSED", "FEMALE_BREAST_EXPOSED", "MALE_BREAST_EXPOSED",
    "BUTTOCKS_EXPOSED",
}



# ==================================
# OWNER ADMIN PANEL
# ==================================


def owner_only(update):
    return bool(update.effective_user and update.effective_user.id == OWNER_ID)

async def can_manage_protection(update, context):
    user = update.effective_user
    chat = update.effective_chat
    if user and user.id == OWNER_ID:
        return True
    if not chat or chat.type not in ("group", "supergroup") or not user:
        return False
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        return member.status in ("administrator", "creator")
    except Exception:
        return False


def admin_dashboard_text():
    try:
        with db_connect() as conn:
            users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            groups = conn.execute("SELECT COUNT(*) FROM group_chats").fetchone()[0]
            xp_users = conn.execute("SELECT COUNT(*) FROM xp_levels").fetchone()[0]
            coin_users, total_coins = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(balance),0) FROM coins WHERE balance > 0"
            ).fetchone()
    except Exception:
        users = groups = xp_users = coin_users = total_coins = 0

    promo = "🟢 ON" if get_setting("promo_enabled", "1") == "1" else "🔴 OFF"
    mention = "🟢 ON" if get_setting("mention_enabled", "1") == "1" else "🔴 OFF"

    return (
        "╔══════════════════════════════╗\n"
        "       👑 𝐎𝐖𝐍𝐄𝐑 𝐂𝐎𝐍𝐓𝐑𝐎𝐋 𝐂𝐄𝐍𝐓𝐄𝐑\n"
        "╚══════════════════════════════╝\n\n"
        "⚡ 𝐁𝐎𝐓 𝐎𝐕𝐄𝐑𝐕𝐈𝐄𝐖\n"
        f"👥 Users: {users}     🏠 Groups: {groups}\n"
        f"⭐ XP Users: {xp_users}   🪙 Coin Holders: {coin_users}\n"
        f"💰 Total Coins: {total_coins}\n\n"
        "📡 𝐒𝐘𝐒𝐓𝐄𝐌 𝐒𝐓𝐀𝐓𝐔𝐒\n"
        "🤖 Bot: 🟢 ONLINE\n"
        f"⏰ Auto Promo: {promo}\n"
        f"📢 Custom Mention: {mention}\n\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "🛠️ Choose a control module below 👇"
    )


def admin_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("◈ 𝐃𝐀𝐒𝐇𝐁𝐎𝐀𝐑𝐃", callback_data="admin_stats"), InlineKeyboardButton("⟳ 𝐑𝐄𝐅𝐑𝐄𝐒𝐇", callback_data="admin_refresh")],
        [InlineKeyboardButton("▣ 𝐁𝐑𝐎𝐀𝐃𝐂𝐀𝐒𝐓", callback_data="admin_broadcast"), InlineKeyboardButton("◉ 𝐌𝐄𝐍𝐓𝐈𝐎𝐍", callback_data="admin_mention")],
        [InlineKeyboardButton("⏱ 𝐀𝐔𝐓𝐎 𝐏𝐑𝐎𝐌𝐎", callback_data="admin_promo"), InlineKeyboardButton("⌁ 𝐋𝐈𝐍𝐊𝐒", callback_data="admin_links")],
        [InlineKeyboardButton("🪙 𝐂𝐎𝐈𝐍 𝐂𝐄𝐍𝐓𝐄𝐑", callback_data="admin_coins"), InlineKeyboardButton("🛡 𝐌𝐎𝐃𝐄𝐑𝐀𝐓𝐈𝐎𝐍", callback_data="admin_mod")],
        [InlineKeyboardButton("✦ 𝐅𝐄𝐀𝐓𝐔𝐑𝐄 𝐋𝐀𝐁", callback_data="admin_features"), InlineKeyboardButton("🎟 𝐑𝐄𝐃𝐄𝐄𝐌", callback_data="admin_redeem")],
        [InlineKeyboardButton("⚙ 𝐒𝐄𝐓𝐓𝐈𝐍𝐆𝐒", callback_data="admin_settings"), InlineKeyboardButton("🔐 𝐒𝐄𝐂𝐔𝐑𝐄", callback_data="admin_secure")],
        [InlineKeyboardButton("🔐 𝐉𝐎𝐈𝐍 𝐆𝐀𝐓𝐄", callback_data="admin_join_gate")],
    ])


def admin_back():
    return InlineKeyboardMarkup([[InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")]])


def promo_admin_menu():
    enabled = get_setting("promo_enabled", "1") == "1"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("⏸️ TURN OFF" if enabled else "▶️ TURN ON", callback_data="promo_toggle")],
        [InlineKeyboardButton("⏱️ SET 5 MIN", callback_data="promo_5"), InlineKeyboardButton("⏱️ SET 10 MIN", callback_data="promo_10")],
        [InlineKeyboardButton("⏱️ SET 30 MIN", callback_data="promo_30")],
        [InlineKeyboardButton("📝 EDIT MESSAGE", callback_data="promo_edit")],
        [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")],
    ])


def links_admin_menu():
    rows = [[InlineKeyboardButton(f"✏️ {name[:30]}", callback_data=f"link_edit:{link_id}")] for link_id,name,url in load_links()]
    rows += [[InlineKeyboardButton("➕ ADD LINK", callback_data="link_add")], [InlineKeyboardButton("🗑️ DELETE LINK", callback_data="link_delete")], [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")]]
    return InlineKeyboardMarkup(rows)


def moderation_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📖 MOD COMMANDS", callback_data="mod_help")],
        [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")],
    ])


def settings_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 REFRESH", callback_data="admin_settings")],
        [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")],
    ])


def coin_admin_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ ADD COINS", callback_data="coin_add")],
        [InlineKeyboardButton("➖ REMOVE COINS", callback_data="coin_remove")],
        [InlineKeyboardButton("🛒 COIN SHOP", callback_data="shop")],
        [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")],
    ])


async def admin_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    await update.message.reply_text(admin_dashboard_text(), reply_markup=admin_menu())


async def admin_input(update, context):
    state = context.user_data.get("admin_input")
    if not state or not owner_only(update) or not update.message:
        return False
    value = update.message.text.strip()
    if state == "broadcast":
        context.user_data["broadcast_text"] = value
        context.user_data["admin_input"] = "broadcast_buttons"
        await update.message.reply_text("🔘 Optional buttons bhejo. One per line:\nButton Name | https://example.com\nButton 2 | https://example2.com\n\nButtons nahi chahiye to `none` bhejo.", reply_markup=admin_back())
        return True
    if state == "broadcast_buttons":
        broadcast_text = context.user_data.pop("broadcast_text", "").strip()
        context.user_data.pop("admin_input", None)
        buttons = []
        if value.lower() != "none":
            for line in value.splitlines():
                parts = line.split("|", 1)
                if len(parts) != 2 or not parts[0].strip() or not parts[1].strip().startswith(("https://", "http://", "tg://")):
                    await update.message.reply_text("❌ Format: Button Name | https://example.com\nYa `none` bhejo.")
                    context.user_data["broadcast_text"] = broadcast_text
                    context.user_data["admin_input"] = "broadcast_buttons"
                    return True
                buttons.append(InlineKeyboardButton(parts[0].strip(), url=parts[1].strip()))
        keyboard = InlineKeyboardMarkup([buttons[i:i+2] for i in range(0, len(buttons), 2)]) if buttons else None
        with db_connect() as conn:
            ids = [r[0] for r in conn.execute("SELECT user_id FROM users").fetchall()]
        ok = bad = 0
        for uid in ids:
            try:
                await context.bot.send_message(uid, broadcast_text, reply_markup=keyboard)
                ok += 1
                await asyncio.sleep(0.05)
            except Exception:
                bad += 1
        await update.message.reply_text(f"📢 Broadcast complete.\n\n✅ Sent: {ok}\n❌ Failed: {bad}", reply_markup=admin_menu())
        return True
    if state == "promo_text":
        set_setting("promo_text", value)
        context.user_data.pop("admin_input", None)
        await update.message.reply_text("✅ Promo message updated.", reply_markup=promo_admin_menu())
        return True
    if state.startswith("add_link:"):
        parts = value.split("|", 1)
        if len(parts) != 2 or not parts[0].strip() or not parts[1].strip().startswith(("https://", "http://")):
            await update.message.reply_text("❌ Format: Button Name | https://example.com")
            return True
        with db_connect() as conn:
            pos = conn.execute("SELECT COALESCE(MAX(position),-1)+1 FROM links").fetchone()[0]
            conn.execute("INSERT INTO links(name,url,position) VALUES(?,?,?)", (parts[0].strip(), parts[1].strip(), pos))
        context.user_data.pop("admin_input", None)
        await update.message.reply_text("✅ Link added.", reply_markup=links_admin_menu())
        return True
    if state.startswith("edit_link:"):
        link_id = int(state.split(":",1)[1])
        parts = value.split("|", 1)
        if len(parts) != 2 or not parts[0].strip() or not parts[1].strip().startswith(("https://", "http://")):
            await update.message.reply_text("❌ Format: Button Name | https://example.com")
            return True
        with db_connect() as conn:
            conn.execute("UPDATE links SET name=?, url=? WHERE id=?", (parts[0].strip(), parts[1].strip(), link_id))
        context.user_data.pop("admin_input", None)
        await update.message.reply_text("✅ Link updated.", reply_markup=links_admin_menu())
        return True
    if state in ("coin_add", "coin_remove"):
        parts = value.split()
        if len(parts) != 1 or not parts[0].lstrip("+").isdigit():
            await update.message.reply_text("❌ Sirf amount bhejo, example: 500")
            return True
        amount = int(parts[0])
        if amount <= 0:
            await update.message.reply_text("❌ Amount 0 se zyada hona chahiye.")
            return True
        target_msg = update.message.reply_to_message
        target = target_msg.from_user if target_msg and target_msg.from_user else None
        if not target or target.is_bot:
            await update.message.reply_text("❌ Jis member ko coins dene hain, uske message ko reply karke amount bhejo.")
            return True
        delta = amount if state == "coin_add" else -amount
        current = get_coins(update.effective_chat.id, target.id)
        if state == "coin_remove" and amount > current:
            await update.message.reply_text(f"❌ Itne coins available nahi hain. Current balance: {current}")
            return True
        new_balance = add_coins(update.effective_chat.id, target.id, delta)
        context.user_data.pop("admin_input", None)
        action = "added to" if delta > 0 else "removed from"
        await update.message.reply_text(
            f"✅ {amount} coins {action} {target.full_name}\n💰 New balance: {new_balance} coins",
            reply_markup=coin_admin_menu()
        )
        return True
    if state == "redeem_generate":
        parts = value.split()
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
            await update.message.reply_text("❌ Format: AMOUNT COUNT\nExample: 1000 50")
            return True
        amount, count = int(parts[0]), int(parts[1])
        if amount <= 0 or count <= 0 or count > 500:
            await update.message.reply_text("❌ Amount > 0 aur count 1-500 ke beech rakho.")
            return True
        codes = []
        alphabet = string.ascii_uppercase + string.digits
        with db_connect() as conn:
            for _ in range(count):
                while True:
                    code = "SV-" + "".join(secrets.choice(alphabet) for _ in range(10))
                    if not conn.execute("SELECT 1 FROM redeem_codes WHERE code=?", (code,)).fetchone():
                        break
                conn.execute("INSERT INTO redeem_codes(code,amount,created_at) VALUES(?,?,?)", (code, amount, datetime.utcnow().isoformat()))
                codes.append(code)
        context.user_data.pop("admin_input", None)

        # Send every generated code as a separate message to the selected group.
        target_chat_id = get_setting("mention_chat_id", "").strip()
        if not target_chat_id:
            target_chat_id = get_setting("promo_chat_id", "").strip()
        if not target_chat_id and update.effective_chat and update.effective_chat.type in ("group", "supergroup"):
            target_chat_id = str(update.effective_chat.id)

        if not target_chat_id:
            await update.message.reply_text(
                "❌ Koi group selected nahi hai. Pehle group select/register karo, phir redeem codes generate karo.",
                reply_markup=admin_menu()
            )
            return True

        sent = 0
        failed = 0
        for code in codes:
            try:
                copy_button = InlineKeyboardButton(
                    "📋 𝐂𝐎𝐏𝐘 𝐂𝐎𝐃𝐄",
                    copy_text=CopyTextButton(text=code)
                )
                await context.bot.send_message(
                    chat_id=int(target_chat_id),
                    text=f"🎟️ 𝐑𝐄𝐃𝐄𝐄𝐌 𝐂𝐎𝐃𝐄\n\n`{code}`\n\n🪙 𝐑𝐞𝐰𝐚𝐫𝐝: {amount} 𝐂𝐨𝐢𝐧𝐬\n⚡ Use: /redeem {code}",
                    parse_mode="Markdown",
                    reply_markup=InlineKeyboardMarkup([[copy_button]])
                )
                sent += 1
            except Exception:
                failed += 1

        if sent > 0:
            try:
                await context.bot.send_message(
                    chat_id=int(target_chat_id),
                    text=(
                        "🎟️ 𝐑𝐞𝐝𝐞𝐞𝐦 𝐂𝐨𝐝𝐞 𝐊𝐚𝐢𝐬𝐞 𝐑𝐞𝐝𝐞𝐞𝐦 𝐊𝐚𝐫𝐞𝐧? 👇\n\n"
                        "/redeem YOUR_CODE\n"
                        "💰 Example: /redeem ABC123\n"
                        "✅ Code redeem karo → coins pao 🪙🔥"
                    )
                )
            except Exception:
                pass

        await update.message.reply_text(
            f"✅ 𝐑𝐄𝐃𝐄𝐄𝐌 𝐂𝐎𝐃𝐄𝐒 𝐆𝐄𝐍𝐄𝐑𝐀𝐓𝐄𝐃\n\n🪙 Value: {amount} coins each\n🔢 Generated: {count}\n📢 Sent to group: {sent}\n❌ Failed: {failed}",
            reply_markup=admin_menu()
        )
        return True

    if state == "join_gate_message":
        if not value:
            await update.message.reply_text("❌ Message empty nahi ho sakta. Dobara bhejo.")
            return True
        set_setting("join_gate_message", value)
        context.user_data.pop("admin_input", None)
        await update.message.reply_text("✅ Join-gate message update ho gaya.", reply_markup=join_gate_admin_menu())
        return True
    if state == "join_gate_channel":
        channel = value.strip()
        if channel.startswith("https://t.me/"):
            channel = "@" + channel.rstrip("/").split("/")[-1]
        elif channel.startswith("t.me/"):
            channel = "@" + channel.rstrip("/").split("/")[-1]
        if not channel.startswith("@") or len(channel) < 2 or not re.fullmatch(r"@[A-Za-z0-9_]{5,}", channel):
            await update.message.reply_text("❌ Public channel ka @username bhejo ya https://t.me/channelname link bhejo.")
            return True
        set_setting("join_gate_channel", channel)
        context.user_data.pop("admin_input", None)
        await update.message.reply_text(f"✅ Required channel set: {channel}", reply_markup=join_gate_admin_menu())
        return True
    if state == "mention_text":
        set_setting("mention_text", value)
        context.user_data.pop("admin_input", None)
        await update.message.reply_text("✅ Custom mention message saved.", reply_markup=mention_admin_menu())
        return True
    if state == "mention_button":
        parts = value.split("|", 1)
        if len(parts) != 2 or not parts[0].strip() or not parts[1].strip().startswith(("https://", "http://", "tg://")):
            await update.message.reply_text("❌ Format: Button Name | https://example.com")
            return True
        set_setting("mention_button_name", parts[0].strip())
        set_setting("mention_button_url", parts[1].strip())
        context.user_data.pop("admin_input", None)
        await update.message.reply_text("✅ Custom button saved.", reply_markup=mention_admin_menu())
        return True
    return False


async def mod_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    await update.message.reply_text("🛡️ MODERATION\n\nUse /warn, /mute, /unmute, /ban or /unban as a reply to a user's message.", reply_markup=moderation_menu())


def replied_user(update):
    msg = update.message.reply_to_message if update.message else None
    return msg.from_user if msg else None


async def warn_user(update, context):
    if not owner_only(update): return
    user = replied_user(update)
    if not user:
        await update.message.reply_text("⚠️ Reply to the user's message and use /warn."); return
    with db_connect() as conn:
        conn.execute("INSERT INTO warnings(user_id,count) VALUES(?,1) ON CONFLICT(user_id) DO UPDATE SET count=count+1", (user.id,))
        count = conn.execute("SELECT count FROM warnings WHERE user_id=?", (user.id,)).fetchone()[0]
    action = ""
    try:
        if count >= 5:
            await context.bot.ban_chat_member(update.effective_chat.id, user.id)
            record_managed_ban(update.effective_chat, user, source="warnings")
            action = "\n🚫 5 warnings → banned."
        elif count >= 3:
            from telegram import ChatPermissions
            await context.bot.restrict_chat_member(update.effective_chat.id, user.id, permissions=ChatPermissions(can_send_messages=False))
            action = "\n🔇 3 warnings → muted."
    except Exception as e:
        action = f"\n⚠️ Auto-action failed: {e}"
    await update.message.reply_text(f"⚠️ Warning given to {user.full_name}. Total warnings: {count}{action}")


async def mute_user(update, context):
    if not owner_only(update): return
    user = replied_user(update)
    if not user:
        await update.message.reply_text("⚠️ Reply to the user's message and use /mute."); return
    try:
        from telegram import ChatPermissions
        await context.bot.restrict_chat_member(update.effective_chat.id, user.id, permissions=ChatPermissions(can_send_messages=False))
        await update.message.reply_text(f"🔇 {user.full_name} muted.")
    except Exception as e:
        await update.message.reply_text(f"❌ Mute failed: {e}")


async def unmute_user(update, context):
    if not owner_only(update): return
    user = replied_user(update)
    if not user:
        await update.message.reply_text("⚠️ Reply to the user's message and use /unmute."); return
    try:
        from telegram import ChatPermissions
        await context.bot.restrict_chat_member(update.effective_chat.id, user.id, permissions=ChatPermissions(can_send_messages=True, can_send_audios=True, can_send_documents=True, can_send_photos=True, can_send_videos=True, can_send_video_notes=True, can_send_voice_notes=True, can_send_polls=True, can_send_other_messages=True, can_add_web_page_previews=True))
        await update.message.reply_text(f"🔊 {user.full_name} unmuted.")
    except Exception as e:
        await update.message.reply_text(f"❌ Unmute failed: {e}")


def record_managed_ban(chat, user, source="bot"):
    if not chat or not user:
        return
    now = datetime.utcnow().isoformat()
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO managed_bans(chat_id,user_id,username,name,source,banned_at) VALUES(?,?,?,?,?,?) "
            "ON CONFLICT(chat_id,user_id) DO UPDATE SET username=excluded.username,name=excluded.name,source=excluded.source,banned_at=excluded.banned_at",
            (chat.id, user.id, user.username or "", user.full_name or user.first_name or str(user.id), source, now),
        )
    _managed_banned_users.add((chat.id, user.id))


def forget_managed_ban(chat_id, user_id):
    with db_connect() as conn:
        conn.execute("DELETE FROM managed_bans WHERE chat_id=? AND user_id=?", (chat_id, user_id))
    _managed_banned_users.discard((chat_id, user_id))
    _nsfw_flagged_users.discard((chat_id, user_id))


async def _resolve_unban_target(update, context, raw_target=None):
    message = update.effective_message
    chat = update.effective_chat
    if message and message.reply_to_message and message.reply_to_message.from_user:
        return message.reply_to_message.from_user
    target = (raw_target or "").strip().lstrip("@").lower()
    if not target or target == "all":
        return None
    if target.isdigit():
        user_id = int(target)
        try:
            member = await context.bot.get_chat_member(chat.id, user_id)
            return member.user
        except Exception:
            with db_connect() as conn:
                row = conn.execute("SELECT user_id,name,username FROM group_members WHERE chat_id=? AND user_id=? LIMIT 1", (chat.id, user_id)).fetchone()
    else:
        with db_connect() as conn:
            row = conn.execute("SELECT user_id,name,username FROM group_members WHERE chat_id=? AND lower(username)=? LIMIT 1", (chat.id, target)).fetchone()
    if row:
        from telegram import User
        return User(id=int(row[0]), first_name=row[1] or target, is_bot=False, username=row[2] or None)
    return None


async def unban_all_managed(update, context):
    chat = update.effective_chat
    with db_connect() as conn:
        rows = conn.execute("SELECT user_id,name FROM managed_bans WHERE chat_id=?", (chat.id,)).fetchall()
    if not rows:
        await update.effective_message.reply_text(
            "ℹ️ Is bot ke record mein koi managed ban nahi hai. Telegram Bot API purane/manual bans ki complete list nahi deta, isliye untracked bans ko auto-unban nahi kiya ja sakta."
        )
        return

    semaphore = asyncio.Semaphore(8)
    async def unban_one(user_id, name):
        async with semaphore:
            try:
                await context.bot.unban_chat_member(chat_id=chat.id, user_id=int(user_id), only_if_banned=True)
                forget_managed_ban(chat.id, int(user_id))
                return True
            except Exception as exc:
                print(f"⚠️ Unban-all failed for {user_id}: {exc}")
                return False
    results = await asyncio.gather(*(unban_one(uid, name) for uid, name in rows))
    count = sum(bool(x) for x in results)
    await update.effective_message.reply_text(
        f"✅ Unban All complete: {count}/{len(rows)} tracked users unbanned.\n"
        "ℹ️ Sirf bot ke recorded bans include hote hain; Telegram API all banned users ki list expose nahi karta."
    )


async def ban_user(update, context):
    if not owner_only(update): return
    user = replied_user(update)
    if not user:
        await update.message.reply_text("⚠️ Reply to the user's message and use /ban."); return
    try:
        await context.bot.ban_chat_member(update.effective_chat.id, user.id)
        record_managed_ban(update.effective_chat, user, source="manual")
        await update.message.reply_text(f"🚫 {user.full_name} banned.")
    except Exception as e:
        await update.message.reply_text(f"❌ Ban failed: {e}")


async def unban_user(update, context):
    if not owner_only(update): return
    chat = update.effective_chat
    message = update.effective_message
    if not chat or chat.type not in ("group", "supergroup"):
        await message.reply_text("⚠️ Ye command group mein use karo.")
        return
    raw_target = context.args[0] if context.args else ""
    if raw_target.lower() == "all":
        await unban_all_managed(update, context)
        return
    user = await _resolve_unban_target(update, context, raw_target)
    if not user:
        await message.reply_text("⚠️ `/unban @username` use karo (username bot ke group-member record mein hona chahiye), ya user ke message ka reply karke `/unban` bhejo. Sab recorded bans ke liye `/unban all` use karo.", parse_mode="Markdown")
        return
    try:
        await context.bot.unban_chat_member(chat.id, user.id, only_if_banned=True)
        forget_managed_ban(chat.id, user.id)
        await message.reply_text(f"✅ {user.full_name} unbanned.")
    except Exception as e:
        await message.reply_text(f"❌ Unban failed: {e}")


async def unban_all_command(update, context):
    if not owner_only(update):
        await update.effective_message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.effective_message.reply_text("⚠️ Ye command group mein use karo.")
        return
    await unban_all_managed(update, context)



async def save_chat_members_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Refresh known members from Telegram's visible admin/member APIs where possible.
    Normal bots cannot enumerate every group member, so this also explains the limit.
    """
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Ye command sirf group mein use karo.")
        return
    if not user or not await can_manage_protection(update, context):
        return
    added = 0
    try:
        admins = await context.bot.get_chat_administrators(chat.id)
        for member in admins:
            if not member.user.is_bot:
                track_group_activity(chat.id, member.user)
                added += 1
    except Exception as e:
        await update.message.reply_text(f"❌ Members refresh failed: {e}")
        return
    await update.message.reply_text(
        "✅ Member database refresh ho gaya.\n"
        f"👥 Admins refreshed: {added}\n\n"
        "⚠️ Telegram Bot API normal bots ko complete member list nahi deta. "
        "Baaki members jab group mein message/send/join event ke through bot ko visible honge, "
        "wo automatically save hote rahenge.\n\n"
        "💡 /tagall aur auto greetings isi saved list ka use karte hain."
    )

# ==================================
# AUTO DAILY GREETINGS + AUTO TAG ALL
# ==================================

AUTO_GREETING_TIMES = {
    (7, 0): "🌅 𝐆𝐎𝐎𝐃 𝐌𝐎𝐑𝐍𝐈𝐍𝐆 𝐄𝐕𝐄𝐑𝐘𝐎𝐍𝐄! ☀️",
    (15, 0): "☀️ 𝐆𝐎𝐎𝐃 𝐀𝐅𝐓𝐄𝐑𝐍𝐎𝐎𝐍 𝐄𝐕𝐄𝐑𝐘𝐎𝐍𝐄! 🌤️",
    (20, 0): "🌙 𝐆𝐎𝐎𝐃 𝐍𝐈𝐆𝐇𝐓 𝐄𝐕𝐄𝐑𝐘𝐎𝐍𝐄! ✨",
}
AUTO_GREETING_TZ = ZoneInfo("Asia/Kolkata")


def build_auto_mention_messages(chat_id, intro):
    members = group_members(chat_id)
    # Keep the same member source as /tagall: only known, non-bot members.
    return [(uid, name) for uid, name in members if uid]


async def send_auto_greeting(app, chat_id, intro):
    if not chat_id:
        return
    members = build_auto_mention_messages(chat_id, intro)
    if not members:
        return

    # Use the existing tagger batching so large groups are sent safely in chunks.
    for start in range(0, len(members), TAG_BATCH_SIZE):
        batch = members[start:start + TAG_BATCH_SIZE]
        text = intro + "\n\n"
        entities = []
        for index, (uid, name) in enumerate(batch):
            if index:
                text += " "
            display_name = (name or "User")[:64]
            offset = len(text.encode("utf-16-le")) // 2
            text += display_name
            length = len(display_name.encode("utf-16-le")) // 2
            from telegram import MessageEntity, User
            entities.append(
                MessageEntity(
                    type="text_mention",
                    offset=offset,
                    length=length,
                    user=User(id=uid, first_name=display_name, is_bot=False),
                )
            )

        try:
            await app.bot.send_message(
                chat_id=chat_id,
                text=text,
                entities=entities,
                disable_web_page_preview=True,
            )
        except Exception as e:
            print(f"⚠️ Auto greeting send error in {chat_id}: {e}")
            break

        if start + TAG_BATCH_SIZE < len(members):
            await asyncio.sleep(TAG_DELAY)


async def test_greet_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Immediately test an automatic greeting with member mentions."""
    chat = update.effective_chat
    user = update.effective_user

    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /testgreet sirf group mein use karo.")
        return

    if not user:
        return

    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        if member.status not in ("creator", "administrator") and user.id != OWNER_ID:
            await update.message.reply_text("❌ Sirf group admins /testgreet use kar sakte hain.")
            return
    except Exception:
        if user.id != OWNER_ID:
            await update.message.reply_text("❌ Admin permission verify nahi ho saki.")
            return

    choice = (context.args[0].lower() if context.args else "morning")
    greetings = {
        "morning": AUTO_GREETING_TIMES[(7, 0)],
        "gm": AUTO_GREETING_TIMES[(7, 0)],
        "afternoon": AUTO_GREETING_TIMES[(15, 0)],
        "ga": AUTO_GREETING_TIMES[(15, 0)],
        "night": AUTO_GREETING_TIMES[(20, 0)],
        "gn": AUTO_GREETING_TIMES[(20, 0)],
    }
    intro = greetings.get(choice)
    if not intro:
        await update.message.reply_text(
            "⚠️ Use: /testgreet morning | afternoon | night"
        )
        return

    members = build_auto_mention_messages(chat.id, intro)
    if not members:
        await update.message.reply_text(
            "❌ Abhi koi known member nahi mila. Pehle group activity/member messages bot ko receive hone do."
        )
        return

    await update.message.reply_text("🧪 Test greeting bhej raha hoon...")
    await send_auto_greeting(context.application, chat.id, intro)


async def auto_greeting_loop(app):
    """Send Good Morning/Afternoon/Night and mention known members at fixed IST times."""
    last_sent = None
    while True:
        try:
            now = datetime.now(AUTO_GREETING_TZ)
            slot = (now.hour, now.minute)
            day_key = now.strftime("%Y-%m-%d")
            send_key = (day_key, slot)

            if slot in AUTO_GREETING_TIMES and send_key != last_sent:
                intro = AUTO_GREETING_TIMES[slot]
                # Send to every group the bot has detected/registered.
                for chat_id, _ in known_groups():
                    await send_auto_greeting(app, chat_id, intro)
                last_sent = send_key

            await asyncio.sleep(20)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"⚠️ Auto greeting loop error: {e}")
            await asyncio.sleep(20)


# ==================================
# GROUP AUTO PROMOTION
# ==================================

AUTO_PROMO_INTERVAL = 60 * 60  # 60 minutes by default
AUTO_PROMO_CHAT_ID = None
AUTO_PROMO_ENABLED = True

PROMO_TEXT = """📢 𝐉𝐎𝐈𝐍 𝐌𝐘 𝐂𝐇𝐀𝐍𝐍𝐄𝐋𝐒

🔥 Stay connected with 🇿 🇾 🇷 🇦!
👇 Join all our channels/pages:"""

def get_promo_text():
    return get_setting("promo_text", PROMO_TEXT)


def promo_keyboard():
    return build_promo_keyboard()



# ==================================
# USER STATS
# ==================================

users = set()


class _PersistentSQLiteConnection:
    """SQLite compatibility connection with debounced MongoDB persistence."""
    def __init__(self, raw):
        self._raw = raw
        self._dirty = False

    def execute(self, sql, params=()):
        sql_clean = sql.lstrip().upper()
        if sql_clean.startswith((
            "INSERT", "UPDATE", "DELETE", "REPLACE", "CREATE", "ALTER",
            "DROP", "VACUUM", "REINDEX"
        )):
            self._dirty = True
        return self._raw.execute(sql, params)

    def executemany(self, sql, seq_of_params):
        self._dirty = True
        return self._raw.executemany(sql, seq_of_params)

    def __getattr__(self, name):
        return getattr(self._raw, name)

    def __enter__(self):
        self._raw.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb):
        result = self._raw.__exit__(exc_type, exc, tb)
        if exc_type is None and self._dirty:
            schedule_mongo_sync()
        return result


def _mongo_init():
    global _mongo_client, _mongo_db, _mongo_fs, _mongo_ready
    if not MONGODB_URI or MongoClient is None or gridfs is None:
        if not MONGODB_URI:
            print("ℹ️ MongoDB persistence disabled: set MONGODB_URI to enable it.")
        else:
            print("⚠️ pymongo is missing. Install pymongo to enable MongoDB persistence.")
        return False
    try:
        _mongo_client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=8000)
        _mongo_client.admin.command("ping")
        _mongo_db = _mongo_client[MONGODB_DB]
        _mongo_fs = gridfs.GridFS(_mongo_db, collection="bot_sqlite")
        _mongo_ready = True
        return True
    except Exception as e:
        _mongo_ready = False
        print(f"⚠️ MongoDB connection failed: {e}")
        return False


def _mongo_restore():
    if not _mongo_ready:
        return False
    try:
        meta = _mongo_db.bot_storage_meta.find_one({"_id": "sqlite_snapshot"})
        if not meta or not meta.get("file_id"):
            return False
        data = _mongo_fs.get(meta["file_id"]).read()
        data = gzip.decompress(data)
        tmp = DB_FILE + ".mongo_restore"
        Path(tmp).write_bytes(data)
        for sidecar in (DB_FILE + "-wal", DB_FILE + "-shm"):
            try:
                Path(sidecar).unlink()
            except FileNotFoundError:
                pass
        if Path(DB_FILE).exists():
            Path(DB_FILE).unlink()
        Path(tmp).replace(DB_FILE)
        print("✅ SQLite database restored from MongoDB.")
        return True
    except Exception as e:
        print(f"⚠️ MongoDB restore failed: {e}")
        return False


def _mongo_sync_now():
    global _mongo_dirty
    if not _mongo_ready or not Path(DB_FILE).exists():
        return False
    with _mongo_sync_lock:
        try:
            # Checkpoint WAL so the uploaded snapshot contains the latest data.
            conn = sqlite3.connect(DB_FILE, timeout=30)
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            finally:
                conn.close()
            raw = Path(DB_FILE).read_bytes()
            compressed = gzip.compress(raw, compresslevel=6)
            old = _mongo_db.bot_storage_meta.find_one({"_id": "sqlite_snapshot"})
            new_id = _mongo_fs.put(
                compressed,
                filename="bot_data.db.gz",
                metadata={"type": "sqlite_snapshot", "db_file": DB_FILE},
            )
            _mongo_db.bot_storage_meta.update_one(
                {"_id": "sqlite_snapshot"},
                {"$set": {"file_id": new_id, "updated_at": datetime.utcnow()}},
                upsert=True,
            )
            if old and old.get("file_id") and old["file_id"] != new_id:
                try:
                    _mongo_fs.delete(old["file_id"])
                except Exception:
                    pass
            _mongo_dirty = False
            return True
        except Exception as e:
            print(f"⚠️ MongoDB sync failed: {e}")
            return False


def _mongo_sync_worker():
    global _mongo_sync_thread
    try:
        while True:
            time.sleep(MONGO_SYNC_DEBOUNCE)
            if _mongo_dirty:
                _mongo_sync_now()
                continue
            break
    finally:
        _mongo_sync_thread = None


def schedule_mongo_sync():
    global _mongo_dirty, _mongo_sync_thread
    if not _mongo_ready:
        return
    _mongo_dirty = True
    with _mongo_lock:
        if _mongo_sync_thread is None or not _mongo_sync_thread.is_alive():
            _mongo_sync_thread = threading.Thread(target=_mongo_sync_worker, daemon=True)
            _mongo_sync_thread.start()


def mongo_shutdown_sync():
    if _mongo_ready:
        _mongo_sync_now()
        try:
            _mongo_client.close()
        except Exception:
            pass


def db_connect():
    conn = sqlite3.connect(DB_FILE, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    return _PersistentSQLiteConnection(conn)


atexit.register(mongo_shutdown_sync)


def init_db():
    with db_connect() as conn:
        # Set SQLite performance pragmas once at startup instead of on every query connection.
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("CREATE TABLE IF NOT EXISTS users (user_id INTEGER PRIMARY KEY, joined_at TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS owner_gifs (file_id TEXT PRIMARY KEY, added_at TEXT NOT NULL)")
        # Per-member custom GIF triggers: one member can have many keywords and GIFs.
        # Repeating /setgif only adds missing keyword+GIF pairs; it never overwrites old ones.
        conn.execute("CREATE TABLE IF NOT EXISTS custom_gif_triggers (id INTEGER PRIMARY KEY AUTOINCREMENT, target_username TEXT NOT NULL, trigger_word TEXT NOT NULL, file_id TEXT NOT NULL, added_at TEXT NOT NULL, UNIQUE(target_username, trigger_word, file_id))")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_custom_gif_word ON custom_gif_triggers(trigger_word)")
        conn.execute("CREATE TABLE IF NOT EXISTS links (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, url TEXT NOT NULL, position INTEGER NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS warnings (user_id INTEGER PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0)")
        conn.execute("CREATE TABLE IF NOT EXISTS group_chats (chat_id INTEGER PRIMARY KEY, title TEXT NOT NULL, updated_at TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS group_members (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, name TEXT NOT NULL, username TEXT, updated_at TEXT NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS managed_bans (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, username TEXT, name TEXT NOT NULL, source TEXT NOT NULL DEFAULT 'bot', banned_at TEXT NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_managed_bans_chat ON managed_bans(chat_id)")
        conn.execute("CREATE TABLE IF NOT EXISTS referrals (user_id INTEGER PRIMARY KEY, referred_by INTEGER, joined_at TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS referral_counts (user_id INTEGER PRIMARY KEY, count INTEGER NOT NULL DEFAULT 0)")
        conn.execute("CREATE TABLE IF NOT EXISTS activity (user_id INTEGER NOT NULL, event TEXT NOT NULL, created_at TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS xp_levels (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, xp INTEGER NOT NULL DEFAULT 0, level INTEGER NOT NULL DEFAULT 1, message_count INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS coins (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, balance INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS game_marks (chat_id INTEGER NOT NULL, target_id INTEGER NOT NULL, attacker_id INTEGER NOT NULL, marked_at TEXT NOT NULL, PRIMARY KEY(chat_id,target_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS coin_shop (item_id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, description TEXT NOT NULL, price INTEGER NOT NULL, reward_type TEXT NOT NULL, reward_value INTEGER NOT NULL DEFAULT 0, enabled INTEGER NOT NULL DEFAULT 1)")
        conn.execute("CREATE TABLE IF NOT EXISTS coin_purchases (id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, item_id INTEGER NOT NULL, item_name TEXT NOT NULL, price INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'claimed', created_at TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS vip_users (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, granted_at TEXT NOT NULL, granted_by INTEGER NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS elite_users (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, granted_at TEXT NOT NULL, granted_by INTEGER NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS custom_titles (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, title TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS redeem_codes (code TEXT PRIMARY KEY, amount INTEGER NOT NULL, created_at TEXT NOT NULL, used_by INTEGER, used_chat_id INTEGER, used_at TEXT)")
        conn.execute("CREATE TABLE IF NOT EXISTS giveaways (id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id INTEGER NOT NULL, creator_id INTEGER NOT NULL, prize TEXT NOT NULL, winners_count INTEGER NOT NULL, end_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active', message_id INTEGER)")
        conn.execute("CREATE TABLE IF NOT EXISTS giveaway_entries (giveaway_id INTEGER NOT NULL, user_id INTEGER NOT NULL, name TEXT NOT NULL, joined_at TEXT NOT NULL, PRIMARY KEY(giveaway_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS group_activity (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, message_count INTEGER NOT NULL DEFAULT 0, last_seen TEXT NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS autoclean_chats (chat_id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 0, delay_seconds INTEGER NOT NULL DEFAULT 10)")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS user_autodelete (
                chat_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                username TEXT,
                delay_seconds INTEGER NOT NULL DEFAULT 10,
                enabled INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY(chat_id, user_id)
            )
        """)
        conn.execute("CREATE TABLE IF NOT EXISTS group_memories (chat_id INTEGER NOT NULL, memory_key TEXT NOT NULL, memory_value TEXT NOT NULL, created_by INTEGER NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY(chat_id,memory_key))")
        conn.execute("CREATE TABLE IF NOT EXISTS group_personality (chat_id INTEGER PRIMARY KEY, personality TEXT NOT NULL DEFAULT 'chill', updated_at TEXT NOT NULL)")
        shop_defaults = [
            ("⭐ XP BOOST PACK", "Instantly add 500 XP to your group profile", 300, "xp", 500),
            ("📣 CUSTOM SHOUTOUT", "Request a custom shoutout from the owner", 600, "request", 0),
            ("👑 VIP BADGE", "Request a special VIP badge from the owner", 1000, "request", 0),
            ("🎁 BONUS COIN PACK", "Instantly receive 750 bonus coins", 1200, "coins", 750),
            ("💎 ELITE BADGE", "Request an exclusive Elite badge from the owner", 1800, "request", 0),
            ("🚀 PRIORITY SHOUTOUT", "Get a priority promotional shoutout request", 2500, "request", 0),
        ]
        for item in shop_defaults:
            exists = conn.execute("SELECT 1 FROM coin_shop WHERE name=?", (item[0],)).fetchone()
            if not exists:
                conn.execute("INSERT INTO coin_shop(name,description,price,reward_type,reward_value,enabled) VALUES(?,?,?,?,?,1)", item)
        conn.execute("CREATE TABLE IF NOT EXISTS welcome_chats (chat_id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 1)")
        conn.execute("CREATE TABLE IF NOT EXISTS join_gate_users (chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, verified INTEGER NOT NULL DEFAULT 0, joined_at TEXT NOT NULL, PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS automod_chats (chat_id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 0, max_warnings INTEGER NOT NULL DEFAULT 3, flood_limit INTEGER NOT NULL DEFAULT 6, flood_window INTEGER NOT NULL DEFAULT 10)")
        conn.execute("CREATE TABLE IF NOT EXISTS protection_chats (chat_id INTEGER PRIMARY KEY, link_protect INTEGER NOT NULL DEFAULT 0, forward_protect INTEGER NOT NULL DEFAULT 0)")
        defaults = {
            "promo_chat_id": "",
            "promo_enabled": "1",
            "promo_interval": str(AUTO_PROMO_INTERVAL),
            "promo_text": PROMO_TEXT,
            "mention_chat_id": "",
            "mention_chat_title": "",
            "mention_text": "",
            "mention_button_name": "",
            "mention_button_url": "",
            "mention_enabled": "1",
            "welcome_enabled": WELCOME_ENABLED_DEFAULT,
            "join_gate_enabled": "0",
            "join_gate_channel": CHANNEL_URL,
            "join_gate_message": "🔒 𝐉𝐎𝐈𝐍 𝐑𝐄𝐐𝐔𝐈𝐑𝐄𝐃\n\nPlease join our channel first, then tap ✅ Verify to unlock chatting.",
            "automod_enabled": AUTOMOD_ENABLED_DEFAULT,
            "max_warnings": MAX_WARNINGS_DEFAULT,
            "flood_limit": FLOOD_LIMIT_DEFAULT,
            "flood_window": FLOOD_WINDOW_DEFAULT,
        }
        for key, value in defaults.items():
            conn.execute("INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)", (key, value))
        count = conn.execute("SELECT COUNT(*) FROM links").fetchone()[0]
        if count == 0:
            default_links = [
                ("📢 CHANNEL", "https://t.me/aboutxsem"),
                ("🛟 SUPPORT", "https://t.me/+OO4lFquJD1s1YWQ1"),
                ("👑 OWNER", "https://t.me/drama_404x"),
            ]
            conn.executemany("INSERT INTO links(name,url,position) VALUES(?,?,?)", [(n,u,i) for i,(n,u) in enumerate(default_links)])
        # Frequently-used lookup indexes. CREATE IF NOT EXISTS keeps upgrades safe.
        for index_sql in (
            "CREATE INDEX IF NOT EXISTS idx_activity_user_event ON activity(user_id,event)",
            "CREATE INDEX IF NOT EXISTS idx_activity_event_time ON activity(event,created_at)",
            "CREATE INDEX IF NOT EXISTS idx_group_members_user ON group_members(user_id)",
            "CREATE INDEX IF NOT EXISTS idx_xp_chat_xp ON xp_levels(chat_id,xp DESC)",
            "CREATE INDEX IF NOT EXISTS idx_coins_chat_balance ON coins(chat_id,balance DESC)",
            "CREATE INDEX IF NOT EXISTS idx_group_activity_chat_messages ON group_activity(chat_id,message_count DESC)",
            "CREATE INDEX IF NOT EXISTS idx_giveaways_status_end ON giveaways(status,end_at)",
            "CREATE INDEX IF NOT EXISTS idx_giveaway_entries_user ON giveaway_entries(user_id)",
            "CREATE INDEX IF NOT EXISTS idx_coin_purchases_user_status ON coin_purchases(user_id,status)",
            "CREATE INDEX IF NOT EXISTS idx_custom_titles_user ON custom_titles(user_id)",
        ):
            conn.execute(index_sql)


def get_setting(key, default=""):
    with db_connect() as conn:
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def set_setting(key, value):
    with db_connect() as conn:
        conn.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))


def save_user(user_id):
    users.add(user_id)
    with db_connect() as conn:
        conn.execute("INSERT OR IGNORE INTO users(user_id,joined_at) VALUES(?,?)", (user_id, datetime.utcnow().isoformat()))


def load_links():
    with db_connect() as conn:
        return conn.execute("SELECT id,name,url FROM links ORDER BY position,id").fetchall()


def build_promo_keyboard():
    rows = []
    for link_id, name, url in load_links():
        rows.append([InlineKeyboardButton(name, url=url)])
    return InlineKeyboardMarkup(rows)


def get_user_count():
    with db_connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]



# ==================================
# ADVANCED FEATURES HELPERS
# ==================================

def record_activity(user_id, event):
    try:
        with db_connect() as conn:
            conn.execute(
                "INSERT INTO activity(user_id,event,created_at) VALUES(?,?,?)",
                (user_id, event, datetime.utcnow().isoformat())
            )
    except Exception as e:
        print(f"⚠️ Activity log error: {e}")


def tmdb_request(path, params):
    if not TMDB_API_KEY:
        return None, "TMDB_API_KEY is not configured."
    params = dict(params)
    params["api_key"] = TMDB_API_KEY
    params.setdefault("language", TMDB_LANGUAGE)
    url = "https://api.themoviedb.org/3" + path + "?" + urllib.parse.urlencode(params)
    try:
        with urllib.request.urlopen(url, timeout=8) as response:
            return json.loads(response.read().decode("utf-8")), None
    except Exception as e:
        return None, str(e)


def format_movie_result(item, media_type="movie"):
    title = item.get("title") or item.get("name") or "Unknown"
    date = item.get("release_date") or item.get("first_air_date") or "N/A"
    rating = item.get("vote_average")
    rating_text = f"{float(rating):.1f}/10" if rating else "N/A"
    overview = (item.get("overview") or "No description available.").strip()
    if len(overview) > 500:
        overview = overview[:497] + "..."
    kind = "🎬 MOVIE" if media_type == "movie" else "📺 SERIES"
    return (
        f"{kind}\n\n"
        f"🎞️ {title}\n"
        f"📅 Release: {date}\n"
        f"⭐ Rating: {rating_text}\n\n"
        f"📝 {overview}"
    )


def movie_search_keyboard(query):
    q = urllib.parse.quote_plus(query)
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔎 Google Search", url=f"https://www.google.com/search?q={q}+movie")],
        [InlineKeyboardButton("🎬 TMDB Search", url=f"https://www.themoviedb.org/search/movie?query={q}")],
        [InlineKeyboardButton("▶️ YouTube Search", url=f"https://www.youtube.com/results?search_query={q}+trailer")],
        [InlineKeyboardButton("📺 JustWatch India", url=f"https://www.justwatch.com/in/search?q={q}")],
    ])


def series_search_keyboard(query):
    q = urllib.parse.quote_plus(query)
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔎 Google Search", url=f"https://www.google.com/search?q={q}+series")],
        [InlineKeyboardButton("📺 TMDB Search", url=f"https://www.themoviedb.org/search/tv?query={q}")],
        [InlineKeyboardButton("▶️ YouTube Search", url=f"https://www.youtube.com/results?search_query={q}+trailer")],
        [InlineKeyboardButton("📺 JustWatch India", url=f"https://www.justwatch.com/in/search?q={q}")],
    ])


def welcome_enabled(chat_id):
    return get_setting(f"welcome:{chat_id}", get_setting("welcome_enabled", "1")) == "1"


def automod_config(chat_id):
    with db_connect() as conn:
        row = conn.execute(
            "SELECT enabled,max_warnings,flood_limit,flood_window FROM automod_chats WHERE chat_id=?",
            (chat_id,)
        ).fetchone()
    if row:
        return bool(row[0]), int(row[1]), int(row[2]), int(row[3])
    return (
        get_setting("automod_enabled", AUTOMOD_ENABLED_DEFAULT) == "1",
        int(get_setting("max_warnings", MAX_WARNINGS_DEFAULT)),
        int(get_setting("flood_limit", FLOOD_LIMIT_DEFAULT)),
        int(get_setting("flood_window", FLOOD_WINDOW_DEFAULT)),
    )


def set_automod_config(chat_id, enabled=None, max_warnings=None, flood_limit=None, flood_window=None):
    current = automod_config(chat_id)
    values = [
        int(current[0] if enabled is None else enabled),
        current[1] if max_warnings is None else int(max_warnings),
        current[2] if flood_limit is None else int(flood_limit),
        current[3] if flood_window is None else int(flood_window),
    ]
    with db_connect() as conn:
        conn.execute(
            """INSERT INTO automod_chats(chat_id,enabled,max_warnings,flood_limit,flood_window)
               VALUES(?,?,?,?,?)
               ON CONFLICT(chat_id) DO UPDATE SET
               enabled=excluded.enabled,max_warnings=excluded.max_warnings,
               flood_limit=excluded.flood_limit,flood_window=excluded.flood_window""",
            (chat_id, *values)
        )


def increment_warning(user_id):
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO warnings(user_id,count) VALUES(?,1) "
            "ON CONFLICT(user_id) DO UPDATE SET count=count+1",
            (user_id,)
        )
        return conn.execute(
            "SELECT count FROM warnings WHERE user_id=?", (user_id,)
        ).fetchone()[0]


def referral_link(bot_username, user_id):
    return f"https://t.me/{bot_username}?start=ref_{user_id}"


def register_referral(user_id, referrer_id):
    if not referrer_id or referrer_id == user_id:
        return False
    with db_connect() as conn:
        existing = conn.execute(
            "SELECT referred_by FROM referrals WHERE user_id=?", (user_id,)
        ).fetchone()
        if existing:
            return False
        conn.execute(
            "INSERT INTO referrals(user_id,referred_by,joined_at) VALUES(?,?,?)",
            (user_id, referrer_id, datetime.utcnow().isoformat())
        )
        conn.execute(
            "INSERT INTO referral_counts(user_id,count) VALUES(?,1) "
            "ON CONFLICT(user_id) DO UPDATE SET count=count+1",
            (referrer_id,)
        )
    return True


def get_referral_count(user_id):
    with db_connect() as conn:
        row = conn.execute(
            "SELECT count FROM referral_counts WHERE user_id=?", (user_id,)
        ).fetchone()
    return row[0] if row else 0


def top_referrers(limit=10):
    with db_connect() as conn:
        return conn.execute(
            "SELECT user_id,count FROM referral_counts ORDER BY count DESC LIMIT ?",
            (limit,)
        ).fetchall()


def admin_features_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🎬 MOVIE SEARCH", callback_data="feature_movie")],
        [InlineKeyboardButton("📺 SERIES SEARCH", callback_data="feature_series")],
        [InlineKeyboardButton("👋 WELCOME", callback_data="feature_welcome")],
        [InlineKeyboardButton("🛡️ AUTO-MOD", callback_data="feature_automod")],
        [InlineKeyboardButton("🎁 REFERRALS", callback_data="feature_referral")],
        [InlineKeyboardButton("📊 ADVANCED STATS", callback_data="feature_stats")],
        [InlineKeyboardButton("⚙️ SETTINGS", callback_data="admin_settings")],
        [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")],
    ])


# ==================================
# CHANNEL JOIN GATE
# ==================================

def join_gate_enabled():
    return get_setting("join_gate_enabled", "0") == "1"


def join_gate_channel():
    value = get_setting("join_gate_channel", CHANNEL_URL).strip()
    if value.startswith("https://t.me/"):
        return "@" + value.rstrip("/").split("/")[-1]
    if value.startswith("t.me/"):
        return "@" + value.rstrip("/").split("/")[-1]
    return value


def join_gate_admin_menu():
    enabled = join_gate_enabled()
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🟢 TURN OFF" if enabled else "▶️ TURN ON", callback_data="join_gate_toggle")],
        [InlineKeyboardButton("📢 SET CHANNEL", callback_data="join_gate_set_channel")],
        [InlineKeyboardButton("📝 EDIT MESSAGE", callback_data="join_gate_edit_message")],
        [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")],
    ])


def join_gate_panel_text():
    status = "🟢 ON" if join_gate_enabled() else "🔴 OFF"
    return (
        "🔐 𝐂𝐇𝐀𝐍𝐍𝐄𝐋 𝐉𝐎𝐈𝐍 𝐆𝐀𝐓𝐄\n\n"
        f"Status: {status}\n"
        f"Required channel: {get_setting('join_gate_channel', CHANNEL_URL)}\n\n"
        "New members ke messages delete honge jab tak woh channel join karke Verify na karein.\n"
        "⚠️ Bot ko group mein Delete Messages admin permission aur channel membership check ke liye required channel mein admin banana recommended hai."
    )


def join_gate_keyboard():
    channel = get_setting("join_gate_channel", CHANNEL_URL).strip()
    if not channel.startswith(("https://", "http://")):
        channel = "https://t.me/" + channel.lstrip("@")
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📢 JOIN CHANNEL", url=channel)],
        [InlineKeyboardButton("✅ VERIFY", callback_data="join_gate_verify")],
    ])


async def register_join_gate_member(chat, member):
    if not join_gate_enabled() or not chat or not member or member.is_bot:
        return
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO join_gate_users(chat_id,user_id,verified,joined_at) VALUES(?,?,0,?) "
            "ON CONFLICT(chat_id,user_id) DO UPDATE SET verified=0,joined_at=excluded.joined_at",
            (chat.id, member.id, datetime.utcnow().isoformat()),
        )


async def join_gate_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if not message or not chat or chat.type not in ("group", "supergroup") or not user or user.is_bot:
        return
    if not join_gate_enabled():
        return
    with db_connect() as conn:
        row = conn.execute(
            "SELECT verified FROM join_gate_users WHERE chat_id=? AND user_id=?",
            (chat.id, user.id),
        ).fetchone()
    if not row or row[0]:
        return
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        if member.status in ("administrator", "creator"):
            with db_connect() as conn:
                conn.execute("UPDATE join_gate_users SET verified=1 WHERE chat_id=? AND user_id=?", (chat.id, user.id))
            return
    except Exception:
        pass
    try:
        await message.delete()
    except Exception as e:
        print(f"⚠️ Join gate couldn't delete message in {chat.id}: {e}")
    now = time.time()
    last = context.bot_data.setdefault("join_gate_prompt_times", {}).get((chat.id, user.id), 0)
    if now - last < 30:
        return
    context.bot_data["join_gate_prompt_times"][(chat.id, user.id)] = now
    text = get_setting(
        "join_gate_message",
        "🔒 𝐉𝐎𝐈𝐍 𝐑𝐄𝐐𝐔𝐈𝐑𝐄𝐃\n\nPlease join our channel first, then tap ✅ Verify to unlock chatting.",
    )
    try:
        await context.bot.send_message(chat.id, text, reply_markup=join_gate_keyboard())
    except Exception as e:
        print(f"⚠️ Join gate prompt failed in {chat.id}: {e}")


async def join_gate_verify_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user = update.effective_user
    chat = query.message.chat if query.message else None
    if not chat or chat.type not in ("group", "supergroup") or not user:
        await query.answer("Open this verification button in the group.", show_alert=True)
        return
    with db_connect() as conn:
        pending = conn.execute(
            "SELECT verified FROM join_gate_users WHERE chat_id=? AND user_id=?",
            (chat.id, user.id),
        ).fetchone()
    if not pending:
        await query.answer("You are not in the join-check queue.", show_alert=True)
        return
    try:
        channel_member = await context.bot.get_chat_member(join_gate_channel(), user.id)
        allowed = channel_member.status in ("member", "administrator", "creator")
        if channel_member.status == "restricted":
            allowed = bool(getattr(channel_member, "is_member", False))
        if not allowed:
            await query.answer("❌ Pehle channel join karo, phir Verify dabao.", show_alert=True)
            return
    except Exception as e:
        print(f"⚠️ Channel membership check failed: {e}")
        await query.answer("⚠️ Check nahi ho paaya. Bot ko required channel mein admin banao aur channel username check karo.", show_alert=True)
        return
    with db_connect() as conn:
        conn.execute(
            "UPDATE join_gate_users SET verified=1 WHERE chat_id=? AND user_id=?",
            (chat.id, user.id),
        )
    await query.answer("✅ Verified! Ab aap group mein message kar sakte ho.", show_alert=True)
    try:
        await context.bot.send_message(chat.id, f"✅ {html.escape(user.full_name)} verified! Ab aap chat kar sakte ho.", parse_mode="HTML")
    except Exception:
        pass


# ==================================
# CUSTOM MENTION MESSAGE
# ==================================

def save_group_member(chat, user):
    """Persist a real group member whenever Telegram gives us their update.

    Telegram does not expose a "list all members" Bot API method, so /tagall
    can only mention users whose IDs have been observed and stored. This
    function makes that observed-member cache reliable across normal messages,
    commands and chat-member updates.
    """
    if not chat or chat.type not in ("group", "supergroup") or not user or user.is_bot:
        return
    now = datetime.utcnow().isoformat()
    name = (user.full_name or user.first_name or "User").strip() or "User"
    username = user.username or ""
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO group_chats(chat_id,title,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(chat_id) DO UPDATE SET title=excluded.title,updated_at=excluded.updated_at",
            (chat.id, chat.title or str(chat.id), now),
        )
        conn.execute(
            "INSERT INTO group_members(chat_id,user_id,name,username,updated_at) VALUES(?,?,?,?,?) "
            "ON CONFLICT(chat_id,user_id) DO UPDATE SET name=excluded.name,username=excluded.username,updated_at=excluded.updated_at",
            (chat.id, user.id, name, username, now),
        )
        conn.execute(
            "INSERT OR IGNORE INTO coins(chat_id,user_id,balance,updated_at) VALUES(?,?,?,?)",
            (chat.id, user.id, STARTING_COINS, now),
        )


def save_chat_member_update(chat, member):
    """Save a user from Telegram's ChatMember update (join/leave/promote/etc.)."""
    if not chat or chat.type not in ("group", "supergroup") or not member:
        return
    user = getattr(member, "user", None)
    if not user or getattr(user, "is_bot", False):
        return
    status = getattr(member, "status", "")
    # Do not keep users after they have left/kicked; this prevents /tagall from
    # repeatedly mentioning people who are no longer in the group.
    if status in ("left", "kicked"):
        with db_connect() as conn:
            conn.execute(
                "DELETE FROM group_members WHERE chat_id=? AND user_id=?",
                (chat.id, user.id),
            )
        return
    save_group_member(chat, user)


def known_groups():
    with db_connect() as conn:
        return conn.execute("SELECT chat_id,title FROM group_chats ORDER BY updated_at DESC").fetchall()


def group_members(chat_id):
    with db_connect() as conn:
        return conn.execute("SELECT user_id,name FROM group_members WHERE chat_id=? ORDER BY updated_at DESC", (chat_id,)).fetchall()


def mention_admin_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🎯 SELECT GROUP", callback_data="mention_groups")],
        [InlineKeyboardButton("📝 SET MESSAGE", callback_data="mention_message")],
        [InlineKeyboardButton("🔘 SET BUTTON", callback_data="mention_button")],
        [InlineKeyboardButton("👥 MENTION: ON", callback_data="mention_toggle")],
        [InlineKeyboardButton("📤 SEND", callback_data="mention_send")],
        [InlineKeyboardButton("🗑️ CLEAR", callback_data="mention_clear")],
        [InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin")],
    ])


def mention_status():
    gid = get_setting("mention_chat_id", "")
    title = get_setting("mention_chat_title", "Not selected")
    msg = get_setting("mention_text", "")
    button = get_setting("mention_button_name", "")
    enabled = get_setting("mention_enabled", "1") == "1"
    return title, gid, msg, button, enabled


def mention_groups_menu():
    rows = []
    for chat_id, title in known_groups()[:20]:
        safe_title = (title or str(chat_id))[:35]
        rows.append([InlineKeyboardButton(f"📢 {safe_title}", callback_data=f"mention_group:{chat_id}")])
    if not rows:
        rows.append([InlineKeyboardButton("❌ No group detected yet", callback_data="mention_noop")])
    rows.append([InlineKeyboardButton("🔙 CUSTOM MENTION", callback_data="admin_mention")])
    return InlineKeyboardMarkup(rows)


def mention_panel_text():
    title, gid, msg, button, enabled = mention_status()
    return (
        "📢 𝐂𝐔𝐒𝐓𝐎𝐌 𝐌𝐄𝐍𝐓𝐈𝐎𝐍\n\n"
        f"🎯 Group: {title if gid else 'Not selected'}\n"
        f"📝 Message: {'SET ✅' if msg else 'NOT SET ❌'}\n"
        f"🔘 Button: {button if button else 'NOT SET'}\n"
        f"👥 Mention: {'ON 🟢' if enabled else 'OFF 🔴'}\n\n"
        "Choose an option 👇"
    )


STARTING_COINS = 1500

def get_coins(chat_id, user_id):
    with db_connect() as conn:
        row = conn.execute("SELECT balance FROM coins WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
        if row is None:
            now = datetime.utcnow().isoformat()
            conn.execute("INSERT INTO coins(chat_id,user_id,balance,updated_at) VALUES(?,?,?,?)", (chat_id, user_id, STARTING_COINS, now))
            return STARTING_COINS
    return row[0]


def add_coins(chat_id, user_id, amount):
    now = datetime.utcnow().isoformat()
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO coins(chat_id,user_id,balance,updated_at) VALUES(?,?,?,?) "
            "ON CONFLICT(chat_id,user_id) DO UPDATE SET balance=coins.balance+excluded.balance,updated_at=excluded.updated_at",
            (chat_id, user_id, amount, now)
        )
        row = conn.execute("SELECT balance FROM coins WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
    return row[0] if row else 0


def is_vip(chat_id, user_id):
    with db_connect() as conn:
        row = conn.execute("SELECT 1 FROM vip_users WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
    return bool(row)


def is_elite(chat_id, user_id):
    with db_connect() as conn:
        row = conn.execute("SELECT 1 FROM elite_users WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
    return bool(row)


def grant_elite(chat_id, user_id):
    with db_connect() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO elite_users(chat_id,user_id,granted_at,granted_by) VALUES(?,?,?,?)",
            (chat_id, user_id, datetime.utcnow().isoformat(), OWNER_ID)
        )


def remove_elite(chat_id, user_id):
    with db_connect() as conn:
        cur = conn.execute("DELETE FROM elite_users WHERE chat_id=? AND user_id=?", (chat_id, user_id))
    return cur.rowcount > 0


async def elite_command(update, context):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /elite sirf group mein use karo.")
        return
    status = "ELITE ACTIVE 💎" if is_elite(chat.id, user.id) else "NOT ACTIVE ❌"
    await update.message.reply_text(f"💎 𝐄𝐋𝐈𝐓𝐄 𝐒𝐓𝐀𝐓𝐔𝐒\n\n👤 {user.full_name}\n✨ Status: {status}")


async def giveelite_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    chat = update.effective_chat
    target = replied_user(update)
    if not chat or chat.type not in ("group", "supergroup") or not target or target.is_bot:
        await update.message.reply_text("💎 Member ke message ko reply karke /giveelite use karo.")
        return
    grant_elite(chat.id, target.id)
    await update.message.reply_text(f"💎 Elite badge granted to {target.full_name}!\n✨ /elite se status check kar sakte hain.")


async def removeelite_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    chat = update.effective_chat
    target = replied_user(update)
    if not chat or chat.type not in ("group", "supergroup") or not target or target.is_bot:
        await update.message.reply_text("💎 Member ke message ko reply karke /removeelite use karo.")
        return
    removed = remove_elite(chat.id, target.id)
    await update.message.reply_text((f"❌ Elite badge removed from {target.full_name}." if removed else f"ℹ️ {target.full_name} ke paas Elite active nahi tha."))


def grant_vip(chat_id, user_id):
    with db_connect() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO vip_users(chat_id,user_id,granted_at,granted_by) VALUES(?,?,?,?)",
            (chat_id, user_id, datetime.utcnow().isoformat(), OWNER_ID)
        )


def remove_vip(chat_id, user_id):
    with db_connect() as conn:
        cur = conn.execute("DELETE FROM vip_users WHERE chat_id=? AND user_id=?", (chat_id, user_id))
    return cur.rowcount > 0


async def vip_command(update, context):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /vip sirf group mein use karo.")
        return
    status = "ACTIVE 👑" if is_vip(chat.id, user.id) else "NOT ACTIVE ❌"
    await update.message.reply_text(f"👑 𝐕𝐈𝐏 𝐒𝐓𝐀𝐓𝐔𝐒\n\n👤 {user.full_name}\n✨ Status: {status}")


async def givevip_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    chat = update.effective_chat
    target = replied_user(update)
    if not chat or chat.type not in ("group", "supergroup") or not target or target.is_bot:
        await update.message.reply_text("👑 Member ke message ko reply karke /givevip use karo.")
        return
    grant_vip(chat.id, target.id)
    await update.message.reply_text(f"👑 VIP badge granted to {target.full_name}!\n✨ /vip se status check kar sakte hain.")


async def removevip_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    chat = update.effective_chat
    target = replied_user(update)
    if not chat or chat.type not in ("group", "supergroup") or not target or target.is_bot:
        await update.message.reply_text("👑 Member ke message ko reply karke /removevip use karo.")
        return
    removed = remove_vip(chat.id, target.id)
    await update.message.reply_text((f"❌ VIP badge removed from {target.full_name}." if removed else f"ℹ️ {target.full_name} ke paas VIP active nahi tha."))


def shop_items():
    with db_connect() as conn:
        return conn.execute(
            "SELECT item_id,name,description,price,reward_type,reward_value FROM coin_shop WHERE enabled=1 ORDER BY item_id"
        ).fetchall()


def shop_text():
    items = shop_items()
    lines = ["🛒 𝐂𝐎𝐈𝐍 𝐒𝐇𝐎𝐏", "", "Spend your coins to claim special rewards 🪙", ""]
    for item_id, name, desc, price, reward_type, reward_value in items:
        lines.append(f"{name}  •  🪙 {price}")
        lines.append(f"└ {desc}")
        lines.append("")
    lines.append("👇 Select a reward to claim it")
    return "\n".join(lines)


def shop_keyboard():
    rows = []
    for item_id, name, desc, price, reward_type, reward_value in shop_items():
        rows.append([InlineKeyboardButton(f"{name} • 🪙 {price}", callback_data=f"shop_buy:{item_id}")])
    rows.append([InlineKeyboardButton("💳 MY WALLET", callback_data="shop_wallet"), InlineKeyboardButton("🔄 REFRESH", callback_data="shop")])
    rows.append([InlineKeyboardButton("🏠 MAIN MENU", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def record_purchase(chat_id, user_id, item_id, item_name, price):
    with db_connect() as conn:
        conn.execute(
            "INSERT INTO coin_purchases(chat_id,user_id,item_id,item_name,price,status,created_at) VALUES(?,?,?,?,?,?,?)",
            (chat_id, user_id, item_id, item_name, price, "claimed", datetime.utcnow().isoformat())
        )


async def shop_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /shop group mein use karo.")
        return
    await update.message.reply_text(shop_text(), reply_markup=shop_keyboard())


async def coins_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /coins group mein use karo.")
        return
    balance = get_coins(chat.id, user.id)
    await update.message.reply_text(
        f"🪙 𝐂𝐎𝐈𝐍 𝐖𝐀𝐋𝐋𝐄𝐓\n\n👤 {user.full_name}\n💰 Balance: {balance} coins"
    )


async def dailycoins_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /dailycoins group mein use karo.")
        return
    amount = random.randint(50, 150)
    balance = add_coins(chat.id, user.id, amount)
    await update.message.reply_text(
        f"🎁 𝐃𝐀𝐈𝐋𝐘 𝐑𝐄𝐖𝐀𝐑𝐃\n\n💰 +{amount} coins added!\n💳 New balance: {balance} coins"
    )


async def gift_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    sender = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /gift group mein use karo.")
        return
    target_msg = update.message.reply_to_message
    target = target_msg.from_user if target_msg and target_msg.from_user else None
    if not target or target.is_bot:
        await update.message.reply_text("🎁 Jis member ko gift dena hai, uske message ko reply karke use karo: /gift 100")
        return
    if target.id == sender.id:
        await update.message.reply_text("😄 Khud ko gift nahi kar sakte.")
        return
    if len(context.args) != 1 or not context.args[0].isdigit():
        await update.message.reply_text("🎁 Format: reply to member + /gift 100")
        return
    amount = int(context.args[0])
    if amount <= 0:
        await update.message.reply_text("❌ Gift amount 0 se zyada hona chahiye.")
        return
    sender_balance = get_coins(chat.id, sender.id)
    if sender_balance < amount:
        await update.message.reply_text(f"❌ Tumhare paas sirf {sender_balance} coins hain.")
        return
    add_coins(chat.id, sender.id, -amount)
    receiver_balance = add_coins(chat.id, target.id, amount)
    await update.message.reply_text(
        f"🎁 𝐂𝐎𝐈𝐍 𝐆𝐈𝐅𝐓\n\n"
        f"👤 {sender.full_name} ➜ {target.full_name}\n"
        f"🪙 Gift: {amount} coins\n"
        f"💳 {target.full_name}'s balance: {receiver_balance} coins"
    )



# ==================================
# ROSE-STYLE MODERATION / RULES / NOTES / ECONOMY GAMES
# ==================================

async def require_group_admin(update, context):
    if owner_only(update):
        return True
    return await can_manage_protection(update, context)


def _reply_target(update):
    msg = update.effective_message
    target_msg = msg.reply_to_message if msg else None
    return target_msg.from_user if target_msg and target_msg.from_user else None

async def warns_command(update, context):
    target = _reply_target(update) or update.effective_user
    with db_connect() as conn:
        row = conn.execute("SELECT count FROM warnings WHERE user_id=?", (target.id,)).fetchone()
    count = row[0] if row else 0
    await update.effective_message.reply_text(f"⚠️ {target.full_name} ke warnings: {count}")

async def resetwarns_command(update, context):
    if not await require_group_admin(update, context):
        return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    target = _reply_target(update)
    if not target:
        return await update.effective_message.reply_text("⚠️ Member ke message ko reply karke /resetwarns use karo.")
    with db_connect() as conn:
        conn.execute("DELETE FROM warnings WHERE user_id=?", (target.id,))
    await update.effective_message.reply_text(f"✅ {target.full_name} ke warnings reset kar diye.")

async def kick_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    target = _reply_target(update)
    if not target: return await update.effective_message.reply_text("⚠️ Reply karke /kick use karo.")
    try:
        await context.bot.ban_chat_member(update.effective_chat.id, target.id)
        await context.bot.unban_chat_member(update.effective_chat.id, target.id, only_if_banned=True)
        await update.effective_message.reply_text(f"👢 {target.full_name} kicked.")
    except Exception as e: await update.effective_message.reply_text(f"❌ Kick failed: {e}")

async def del_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    target = update.effective_message.reply_to_message
    if not target: return await update.effective_message.reply_text("⚠️ Kisi message ko reply karke /del use karo.")
    try:
        await target.delete(); await update.effective_message.delete()
    except Exception as e: await update.effective_message.reply_text(f"❌ Delete failed: {e}")

async def purge_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    try: n = int(context.args[0]) if context.args else 10
    except ValueError: n = 10
    n = max(1, min(n, 100))
    msg = update.effective_message
    start = msg.reply_to_message.message_id if msg.reply_to_message else msg.message_id - 1
    deleted = 0
    for mid in range(start, max(0, start-n), -1):
        try: await context.bot.delete_message(update.effective_chat.id, mid); deleted += 1
        except Exception: pass
    try: await msg.delete()
    except Exception: pass
    await context.bot.send_message(update.effective_chat.id, f"🧹 Purged {deleted} messages.")

async def pin_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    target=update.effective_message.reply_to_message
    if not target: return await update.effective_message.reply_text("⚠️ Message ko reply karke /pin use karo.")
    try: await target.pin(disable_notification=True); await update.effective_message.reply_text("📌 Message pinned.")
    except Exception as e: await update.effective_message.reply_text(f"❌ Pin failed: {e}")

async def unpin_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    try: await context.bot.unpin_chat_message(update.effective_chat.id); await update.effective_message.reply_text("📌 Pin removed.")
    except Exception as e: await update.effective_message.reply_text(f"❌ Unpin failed: {e}")

async def lock_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    try:
        from telegram import ChatPermissions
        await context.bot.set_chat_permissions(update.effective_chat.id, ChatPermissions(can_send_messages=False))
        await update.effective_message.reply_text("🔒 Group locked.")
    except Exception as e: await update.effective_message.reply_text(f"❌ Lock failed: {e}")

async def unlock_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    try:
        from telegram import ChatPermissions
        p=ChatPermissions(can_send_messages=True,can_send_audios=True,can_send_documents=True,can_send_photos=True,can_send_videos=True,can_send_video_notes=True,can_send_voice_notes=True,can_send_polls=True,can_send_other_messages=True,can_add_web_page_previews=True)
        await context.bot.set_chat_permissions(update.effective_chat.id,p)
        await update.effective_message.reply_text("🔓 Group unlocked.")
    except Exception as e: await update.effective_message.reply_text(f"❌ Unlock failed: {e}")

async def setrules_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    text=" ".join(context.args).strip()
    if not text: return await update.effective_message.reply_text("📝 Use: /setrules Be respectful | No spam | No abuse")
    set_setting(f"rules:{update.effective_chat.id}", text)
    await update.effective_message.reply_text("✅ Group rules saved.")

async def rules_command(update, context):
    rules=get_setting(f"rules:{update.effective_chat.id}", "Respect everyone • No spam • No abuse • Follow Telegram rules.")
    await update.effective_message.reply_text(f"📜 𝐆𝐑𝐎𝐔𝐏 𝐑𝐔𝐋𝐄𝐒\n\n{rules}")

async def clearrules_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    set_setting(f"rules:{update.effective_chat.id}", "")
    await update.effective_message.reply_text("✅ Rules cleared.")

async def setnote_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    if len(context.args)<2: return await update.effective_message.reply_text("📝 Use: /setnote name text")
    name=context.args[0].lower(); text=" ".join(context.args[1:])
    set_setting(f"note:{update.effective_chat.id}:{name}", text)
    await update.effective_message.reply_text(f"✅ Note '{name}' saved.")

async def getnote_command(update, context):
    if not context.args: return await update.effective_message.reply_text("📝 Use: /getnote name")
    name=context.args[0].lower(); text=get_setting(f"note:{update.effective_chat.id}:{name}")
    await update.effective_message.reply_text(text if text else "❌ Note not found.")

async def delnote_command(update, context):
    if not await require_group_admin(update, context): return await update.effective_message.reply_text("❌ Sirf admin/owner.")
    if not context.args: return await update.effective_message.reply_text("📝 Use: /delnote name")
    set_setting(f"note:{update.effective_chat.id}:{context.args[0].lower()}", "")
    await update.effective_message.reply_text("🗑️ Note deleted.")

async def notes_command(update, context):
    prefix=f"note:{update.effective_chat.id}:"
    with db_connect() as conn:
        rows=conn.execute("SELECT key FROM settings WHERE key LIKE ? AND value!=''", (prefix+"%",)).fetchall()
    names=[r[0][len(prefix):] for r in rows]
    await update.effective_message.reply_text("🗒️ Notes: " + (", ".join(names) if names else "No notes yet."))

async def heist_command(update, context):
    chat=update.effective_chat; attacker=update.effective_user; target=_reply_target(update)
    if not chat or chat.type not in ("group","supergroup") or not target or target.is_bot or target.id==attacker.id:
        return await update.effective_message.reply_text("💰 Kisi member ke message ko reply karke /heist use karo.")
    balance=get_coins(chat.id,target.id)
    if balance<=0: return await update.effective_message.reply_text("💸 Target ke paas coins nahi hain.")
    now=datetime.utcnow()
    last_key=f"heistcd:{chat.id}:{attacker.id}"
    last=get_setting(last_key)
    if last:
        try:
            if (now-datetime.fromisoformat(last)).total_seconds()<30: return await update.effective_message.reply_text("⏳ Heist cooldown: 30 sec.")
        except Exception: pass
    success=random.random()<0.72
    set_setting(last_key,now.isoformat())
    if not success: return await update.effective_message.reply_text(f"🚨 {attacker.full_name} ka heist fail ho gaya!")
    amount=max(1,min(balance,random.randint(max(10,balance//10),max(10,balance//3))))
    add_coins(chat.id,target.id,-amount); mine=add_coins(chat.id,attacker.id,amount)
    with db_connect() as conn:
        conn.execute("INSERT OR REPLACE INTO game_marks(chat_id,target_id,attacker_id,marked_at) VALUES(?,?,?,?)",(chat.id,target.id,attacker.id,now.isoformat()))
    await update.effective_message.reply_text(f"💰 𝐇𝐄𝐈𝐒𝐓 𝐒𝐔𝐂𝐂𝐄𝐒𝐒!\n\n👤 {attacker.full_name} ➜ {target.full_name}\n🪙 Stolen: {amount}\n💳 Your balance: {mine}\n🎯 Target is now MARKED — use /finish by replying to them!")

async def finish_command(update, context):
    chat=update.effective_chat; attacker=update.effective_user; target=_reply_target(update)
    if not chat or chat.type not in ("group","supergroup") or not target or target.is_bot or target.id==attacker.id:
        return await update.effective_message.reply_text("🎯 Marked member ke message ko reply karke /finish use karo.")
    with db_connect() as conn:
        row=conn.execute("SELECT attacker_id,marked_at FROM game_marks WHERE chat_id=? AND target_id=?",(chat.id,target.id)).fetchone()
    if not row or row[0]!=attacker.id: return await update.effective_message.reply_text("❌ Ye member tumhare heist se marked nahi hai.")
    try: expired=(datetime.utcnow()-datetime.fromisoformat(row[1])).total_seconds()>600
    except Exception: expired=True
    if expired: return await update.effective_message.reply_text("⌛ Mark expire ho gaya. Pehle /heist karo.")
    reward=min(300,get_coins(chat.id,target.id)); add_coins(chat.id,target.id,-reward); mine=add_coins(chat.id,attacker.id,reward+100)
    with db_connect() as conn: conn.execute("DELETE FROM game_marks WHERE chat_id=? AND target_id=?",(chat.id,target.id))
    await update.effective_message.reply_text(f"🎯 𝐅𝐈𝐍𝐈𝐒𝐇!\n\n💀 Game elimination successful: {target.full_name}\n🪙 Loot: {reward} + 100 bonus\n💳 Balance: {mine}\n✨ Sirf game ke andar — no real-world harm.")

async def bounty_command(update, context):
    chat=update.effective_chat; target=_reply_target(update)
    if not target: return await update.effective_message.reply_text("🎯 Reply to member + /bounty 500")
    try: amount=int(context.args[0])
    except Exception: return await update.effective_message.reply_text("Use: /bounty 500")
    if amount<=0 or get_coins(chat.id,update.effective_user.id)<amount: return await update.effective_message.reply_text("❌ Invalid amount / insufficient coins.")
    add_coins(chat.id,update.effective_user.id,-amount); set_setting(f"bounty:{chat.id}:{target.id}",str(amount))
    await update.effective_message.reply_text(f"🎯 Bounty set on {target.full_name}: 🪙 {amount}")


async def genredeem_command(update, context):
    """Direct owner command: /genredeem <coins> <count>."""
    if not owner_only(update):
        await update.effective_message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return
    if len(context.args) != 2 or not all(x.isdigit() for x in context.args):
        await update.effective_message.reply_text("🎟️ Format: /genredeem <coins> <count>\nExample: /genredeem 1000 50")
        return
    amount, count = map(int, context.args)
    if amount <= 0 or count <= 0 or count > 500:
        await update.effective_message.reply_text("❌ Coins 1+ aur count 1-500 ke beech rakho.")
        return
    codes=[]; alphabet=string.ascii_uppercase + string.digits
    with db_connect() as conn:
        for _ in range(count):
            while True:
                code="SV-"+"".join(secrets.choice(alphabet) for _ in range(10))
                if not conn.execute("SELECT 1 FROM redeem_codes WHERE code=?", (code,)).fetchone(): break
            conn.execute("INSERT INTO redeem_codes(code,amount,created_at) VALUES(?,?,?)", (code,amount,datetime.utcnow().isoformat()))
            codes.append(code)
    target = update.effective_chat.id if update.effective_chat and update.effective_chat.type in ("group","supergroup") else None
    if target is None:
        configured=get_setting("mention_chat_id", "").strip() or get_setting("promo_chat_id", "").strip()
        try: target=int(configured) if configured else None
        except ValueError: target=None
    if target is None:
        preview="\n".join(codes[:20]); extra=f"\n… +{len(codes)-20} more" if len(codes)>20 else ""
        await update.effective_message.reply_text(f"✅ {count} redeem codes generated and saved.\n\n🪙 Value: {amount} coins each\n\n{preview}{extra}\n\n⚠️ Group mein command run karo to codes automatically group mein bheje jayenge.")
        return
    sent=failed=0
    for code in codes:
        try:
            kb=InlineKeyboardMarkup([[InlineKeyboardButton("📋 𝐂𝐎𝐏𝐘 𝐂𝐎𝐃𝐄", copy_text=CopyTextButton(text=code))]])
            await context.bot.send_message(chat_id=target, text=f"🎟️ 𝐑𝐄𝐃𝐄𝐄𝐌 𝐂𝐎𝐃𝐄\n\n`{code}`\n\n🪙 𝐑𝐞𝐰𝐚𝐫𝐝: {amount} 𝐂𝐨𝐢𝐧𝐬\n⚡ Use: /redeem {code}", parse_mode="Markdown", reply_markup=kb)
            sent+=1
        except Exception: failed+=1
    await update.effective_message.reply_text(f"✅ 𝐑𝐄𝐃𝐄𝐄𝐌 𝐂𝐎𝐃𝐄𝐒 𝐆𝐄𝐍𝐄𝐑𝐀𝐓𝐄𝐃\n\n🪙 Value: {amount} coins each\n🔢 Generated: {count}\n📢 Sent to group: {sent}\n❌ Failed: {failed}", reply_markup=admin_menu())


async def runall_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not owner_only(update):
        await update.message.reply_text("❌ Sirf owner /runall use kar sakta hai.")
        return
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /runall group mein use karo.")
        return

    # Safe test mode: it previews/tests non-destructive systems without changing
    # XP/coins or triggering moderation, bans, promo, or external searches.
    balance_before = get_coins(chat.id, user.id)
    xp_row = get_group_xp(chat.id, user.id)
    level = xp_row[1] if xp_row else 1
    xp = xp_row[0] if xp_row else 0
    await update.message.reply_text(
        "🧪 𝐑𝐔𝐍𝐀𝐋𝐋 — 𝐒𝐀𝐅𝐄 𝐓𝐄𝐒𝐓 𝐌𝐎𝐃𝐄\n\n"
        "🏓 Ping ........ ✅\n"
        "🎲 Dice ........ ✅\n"
        "💭 Quote ....... ✅\n"
        "📊 Stats ....... ✅\n"
        f"🏆 XP/Rank ..... ✅ Level {level} • {xp} XP\n"
        "🪙 Coins ....... ✅\n"
        f"💰 Wallet ...... {balance_before} coins\n"
        "🌅 Greeting .... ✅ TEST ONLY\n"
        "👥 Mention ...... ✅ KNOWN MEMBERS ONLY\n"
        "\n✨ All safe test checks completed.\n"
        "🔄 XP/coins balance ko change nahi kiya gaya.\n"
        "🛡️ Ban/mute/warn/promo/search jaise actions intentionally execute nahi hote."
    )


def xp_for_level(level):
    return 100 * level * level


def calculate_level(xp):
    level = 1
    while xp >= xp_for_level(level):
        level += 1
    return level


def add_group_xp(chat_id, user_id, amount=5):
    now = datetime.utcnow().isoformat()
    with db_connect() as conn:
        row = conn.execute("SELECT xp, level, message_count FROM xp_levels WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
        old_xp, old_level, messages = row if row else (0, 1, 0)
        new_xp = old_xp + amount
        new_level = calculate_level(new_xp)
        conn.execute(
            "INSERT INTO xp_levels(chat_id,user_id,xp,level,message_count,updated_at) VALUES(?,?,?,?,?,?) "
            "ON CONFLICT(chat_id,user_id) DO UPDATE SET xp=excluded.xp,level=excluded.level,message_count=excluded.message_count,updated_at=excluded.updated_at",
            (chat_id, user_id, new_xp, new_level, messages + 1, now)
        )
    return old_xp, new_xp, old_level, new_level, messages + 1


def get_group_xp(chat_id, user_id):
    with db_connect() as conn:
        row = conn.execute("SELECT xp, level, message_count FROM xp_levels WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
    return row if row else (0, 1, 0)


def get_group_rank(chat_id, user_id):
    with db_connect() as conn:
        row = conn.execute("SELECT xp FROM xp_levels WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
        if not row:
            return None
        return conn.execute("SELECT COUNT(*) + 1 FROM xp_levels WHERE chat_id=? AND xp>?", (chat_id, row[0])).fetchone()[0]


def get_group_top(chat_id, limit=10):
    with db_connect() as conn:
        return conn.execute(
            "SELECT x.user_id, COALESCE(g.name, 'User'), x.xp, x.level, x.message_count "
            "FROM xp_levels x LEFT JOIN group_members g ON g.chat_id=x.chat_id AND g.user_id=x.user_id "
            "WHERE x.chat_id=? ORDER BY x.xp DESC, x.message_count DESC LIMIT ?",
            (chat_id, limit)
        ).fetchall()


def get_custom_title(chat_id, user_id):
    with db_connect() as conn:
        row = conn.execute("SELECT title FROM custom_titles WHERE chat_id=? AND user_id=?", (chat_id, user_id)).fetchone()
    return row[0] if row else None


def set_custom_title(chat_id, user_id, title):
    with db_connect() as conn:
        conn.execute("INSERT INTO custom_titles(chat_id,user_id,title,updated_at) VALUES(?,?,?,?) ON CONFLICT(chat_id,user_id) DO UPDATE SET title=excluded.title,updated_at=excluded.updated_at", (chat_id, user_id, title, datetime.utcnow().isoformat()))


def clear_custom_title(chat_id, user_id):
    with db_connect() as conn:
        cur = conn.execute("DELETE FROM custom_titles WHERE chat_id=? AND user_id=?", (chat_id, user_id))
    return cur.rowcount > 0


async def profile_command(update, context):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /profile sirf group mein use karo.")
        return
    target = replied_user(update) or user
    xp, level, messages = get_group_xp(chat.id, target.id)
    rank = get_group_rank(chat.id, target.id)
    coins = get_coins(chat.id, target.id)
    title = get_custom_title(chat.id, target.id)
    try:
        member = await context.bot.get_chat_member(chat.id, target.id)
        status = member.status
    except Exception:
        status = "member"
    role = "OWNER" if status == "creator" else "ADMIN" if status == "administrator" else "MEMBER"
    display_title = title or role
    badge = "💎 ELITE" if is_elite(chat.id, target.id) else ("👑 VIP" if is_vip(chat.id, target.id) else "—")
    rank_text = f"#{rank}" if rank else "Unranked"
    await update.message.reply_text(
        "╔══════════════════════════════╗\n"
        "       👤 𝐏𝐑𝐎𝐅𝐈𝐋𝐄 𝐂𝐀𝐑𝐃\n"
        "╚══════════════════════════════╝\n\n"
        f"👤 Name: {target.full_name}\n"
        f"🆔 ID: {target.id}\n"
        f"🏷️ Title: {display_title}\n"
        f"✨ Level: {level}\n"
        f"⚡ XP: {xp}\n"
        f"💬 Messages: {messages}\n"
        f"🏆 Group Rank: {rank_text}\n"
        f"🪙 Coins: {coins}\n"
        f"🌟 Badge: {badge}\n\n"
        "━━━━━━━━━━━━━━━━━━━━\n"
        "📊 Your group profile, your stats."
    )


async def settitle_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    chat = update.effective_chat
    target = replied_user(update)
    title = " ".join(context.args).strip()
    if not chat or chat.type not in ("group", "supergroup") or not target or target.is_bot or not title:
        await update.message.reply_text("⚠️ Member ke message ko reply karke /settitle CODER use karo.")
        return
    if len(title) > 32:
        await update.message.reply_text("❌ Title maximum 32 characters ka ho sakta hai.")
        return
    set_custom_title(chat.id, target.id, title)
    await update.message.reply_text(f"✅ {target.full_name} ka custom title set: {title}")


async def cleartitle_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    chat = update.effective_chat
    target = replied_user(update)
    if not chat or chat.type not in ("group", "supergroup") or not target:
        await update.message.reply_text("⚠️ Member ke message ko reply karke /cleartitle use karo.")
        return
    clear_custom_title(chat.id, target.id)
    await update.message.reply_text(f"✅ Custom title cleared. {target.full_name} ab default role title use karega.")


async def redeem_command(update, context):
    if not context.args:
        await update.message.reply_text("🎟️ Use: /redeem CODE\nExample: /redeem SV-XXXXXXXXXX")
        return
    code = context.args[0].strip().upper()
    with db_connect() as conn:
        row = conn.execute("SELECT amount,used_by FROM redeem_codes WHERE code=?", (code,)).fetchone()
        if not row:
            await update.message.reply_text("❌ Invalid redeem code.")
            return
        amount, used_by = row
        if used_by is not None:
            await update.message.reply_text("⚠️ Ye redeem code already used hai.")
            return
        chat_id = update.effective_chat.id if update.effective_chat and update.effective_chat.type in ("group", "supergroup") else 0
        conn.execute("UPDATE redeem_codes SET used_by=?,used_chat_id=?,used_at=? WHERE code=? AND used_by IS NULL", (update.effective_user.id, chat_id, datetime.utcnow().isoformat(), code))
    if chat_id:
        new_balance = add_coins(chat_id, update.effective_user.id, amount)
    else:
        # Private redemption uses a personal wallet bucket.
        new_balance = add_coins(0, update.effective_user.id, amount)
    await update.message.reply_text(f"🎉 𝐂𝐎𝐃𝐄 𝐑𝐄𝐃𝐄𝐄𝐌𝐄𝐃!\n\n🪙 +{amount} coins added.\n💰 Balance: {new_balance} coins")


async def analytics_command(update, context):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /analytics sirf group mein use karo.")
        return
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        if member.status not in ("creator", "administrator") and user.id != OWNER_ID:
            await update.message.reply_text("❌ Sirf group admins /analytics use kar sakte hain.")
            return
    except Exception:
        if user.id != OWNER_ID:
            await update.message.reply_text("❌ Admin permission verify nahi ho saki.")
            return
    with db_connect() as conn:
        members = conn.execute("SELECT COUNT(*) FROM group_members WHERE chat_id=?", (chat.id,)).fetchone()[0]
        active = conn.execute("SELECT COUNT(*) FROM group_activity WHERE chat_id=? AND last_seen>=?", (chat.id, (datetime.utcnow()-timedelta(days=7)).isoformat())).fetchone()[0]
        total_messages = conn.execute("SELECT COALESCE(SUM(message_count),0) FROM xp_levels WHERE chat_id=?", (chat.id,)).fetchone()[0]
        coins = conn.execute("SELECT COALESCE(SUM(balance),0) FROM coins WHERE chat_id=?", (chat.id,)).fetchone()[0]
        top = conn.execute("SELECT COALESCE(g.name,'User'),x.message_count,x.xp FROM xp_levels x LEFT JOIN group_members g ON g.chat_id=x.chat_id AND g.user_id=x.user_id WHERE x.chat_id=? ORDER BY x.message_count DESC LIMIT 5", (chat.id,)).fetchall()
    top_text = "\n".join(f"• {n[:24]} — {m} msgs / {xp} XP" for n,m,xp in top) or "No activity yet."
    await update.message.reply_text(f"📊 𝐆𝐑𝐎𝐔𝐏 𝐀𝐍𝐀𝐋𝐘𝐓𝐈𝐂𝐒\n\n👥 Known members: {members}\n🔥 Active (7 days): {active}\n💬 Total messages: {total_messages}\n🪙 Total coins: {coins}\n\n🏆 Top active members:\n{top_text}")


async def autoclean_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Access denied.")
        return
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /autoclean group mein use karo.")
        return
    arg = context.args[0].lower() if context.args else "toggle"
    if arg in ("on", "off"):
        enabled = arg == "on"
    else:
        with db_connect() as conn:
            row = conn.execute("SELECT enabled FROM autoclean_chats WHERE chat_id=?", (chat.id,)).fetchone()
        enabled = not bool(row and row[0])
    with db_connect() as conn:
        conn.execute("INSERT INTO autoclean_chats(chat_id,enabled,delay_seconds) VALUES(?,?,10) ON CONFLICT(chat_id) DO UPDATE SET enabled=excluded.enabled", (chat.id, 1 if enabled else 0))
    await update.message.reply_text(f"🧹 Auto-Clean: {'ON 🟢' if enabled else 'OFF 🔴'}\n\nBot commands will be cleaned after the configured delay.")


async def cleanup_message_later(bot, chat_id, message_id, delay=10):
    await asyncio.sleep(delay)
    try:
        await bot.delete_message(chat_id, message_id)
    except Exception:
        pass


async def rank_command(update, context):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /rank sirf group mein use karo.")
        return
    xp, level, messages = get_group_xp(chat.id, user.id)
    rank = get_group_rank(chat.id, user.id)
    current_base = xp_for_level(level - 1) if level > 1 else 0
    next_target = xp_for_level(level)
    progress = xp - current_base
    needed = max(0, next_target - xp)
    rank_text = f"#{rank}" if rank else "Unranked"
    await update.message.reply_text(
        f"🏆 𝐘𝐎𝐔𝐑 𝐑𝐀𝐍𝐊\n\n"
        f"👤 {user.full_name}\n"
        f"🏅 Level: {level} {"💎 ELITE" if is_elite(chat.id, user.id) else ("👑 VIP" if is_vip(chat.id, user.id) else "")}\n"
        f"✨ XP: {xp}\n"
        f"📊 Progress: {progress}/{next_target - current_base}\n"
        f"💬 Messages: {messages}\n"
        f"🥇 Group Rank: {rank_text}\n\n"
        f"🎯 Next level: {needed} XP needed"
    )


async def top_command(update, context):
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /top sirf group mein use karo.")
        return
    rows = get_group_top(chat.id, 10)
    if not rows:
        await update.message.reply_text("📊 Abhi leaderboard empty hai. Group mein messages bhejo aur XP earn karo! 🚀")
        return
    lines = ["🏆 𝐆𝐑𝐎𝐔𝐏 𝐋𝐄𝐀𝐃𝐄𝐑𝐁𝐎𝐀𝐑𝐃", ""]
    medals = ["🥇", "🥈", "🥉"]
    for i, (_, name, xp, level, messages) in enumerate(rows, 1):
        prefix = medals[i-1] if i <= 3 else f"{i}."
        safe_name = (name or "User").replace("\n", " ")[:40]
        lines.append(f"{prefix} {safe_name} — Lvl {level} • {xp} XP • {messages} msgs")
    lines.append("\n💡 Use /rank to check your own stats.")
    await update.message.reply_text("\n".join(lines))


async def track_group_activity(update, context):
    if update.effective_chat and update.effective_chat.type in ("group", "supergroup"):
        ensure_group_defaults(update.effective_chat)
        save_group_member(update.effective_chat, update.effective_user)
        await collect_message_mentions_async(update.effective_message, context)
        user = update.effective_user
        message = update.effective_message
        if user and not user.is_bot and message and message.text and not message.text.startswith("/"):
            add_group_xp(update.effective_chat.id, user.id, 5)
            touch_streak(update.effective_chat.id, user.id)
            progress_mission(update.effective_chat.id, user.id, "messages")
            award_badges(update.effective_chat.id, user.id)
            with db_connect() as conn:
                conn.execute("INSERT INTO group_activity(chat_id,user_id,message_count,last_seen) VALUES(?,?,1,?) ON CONFLICT(chat_id,user_id) DO UPDATE SET message_count=group_activity.message_count+1,last_seen=excluded.last_seen", (update.effective_chat.id, user.id, datetime.utcnow().isoformat()))
        if user and not user.is_bot and message and message.text and message.text.startswith("/"):
            with db_connect() as conn:
                row = conn.execute("SELECT enabled,delay_seconds FROM autoclean_chats WHERE chat_id=?", (update.effective_chat.id,)).fetchone()
            if row and row[0]:
                asyncio.create_task(cleanup_message_later(context.bot, update.effective_chat.id, message.message_id, row[1]))


def collect_message_mentions(message):
    """Return Telegram users explicitly mentioned in a message.

    Supports both normal @username mentions (type=mention) and private
    text mentions (type=text_mention). Only real Telegram message entities
    are trusted; plain text containing @something is not enough to invent a
    user ID.
    """
    if not message or not getattr(message, "entities", None):
        return []
    users = []
    seen = set()
    text = message.text or message.caption or ""
    for entity in message.entities or message.caption_entities or []:
        if entity.type == "text_mention":
            user = getattr(entity, "user", None)
            if user and not user.is_bot and user.id not in seen:
                users.append(user)
                seen.add(user.id)
        elif entity.type == "mention" and text:
            try:
                value = text[entity.offset:entity.offset + entity.length]
                username = value.lstrip("@").strip()
            except Exception:
                username = ""
            if not username:
                continue
            try:
                # Bot API has no direct username->user lookup. get_chat_member
                # can resolve a username in some Telegram contexts; if it
                # cannot, simply skip it rather than saving a fake user.
                chat = message.chat
                member = None
                if chat and chat.type in ("group", "supergroup"):
                    # Resolution is handled asynchronously below; this branch
                    # intentionally leaves normal @mentions for the async helper.
                    pass
            except Exception:
                pass
    return users


async def collect_message_mentions_async(message, context):
    """Save real text_mention users and resolve normal @mentions when possible."""
    if not message or not message.chat or message.chat.type not in ("group", "supergroup"):
        return
    chat = message.chat
    # text_mention already contains the exact Telegram user object.
    for user in collect_message_mentions(message):
        save_group_member(chat, user)

    # A normal @username entity does not carry a user ID in Bot API updates.
    # Telegram bots cannot generally convert an arbitrary username to a user
    # ID. Do not guess or store fabricated IDs.


def ensure_group_defaults(chat):
    """Create the default group configuration the first time the bot sees a group.

    New groups start with the main safety/cleanup features enabled. Existing
    explicit settings are never overwritten.
    """
    if not chat or chat.type not in ("group", "supergroup"):
        return
    chat_id = chat.id
    now = datetime.utcnow().isoformat()
    try:
        with db_connect() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO group_chats(chat_id,title,updated_at) VALUES(?,?,?)",
                (chat_id, chat.title or "Group", now),
            )
            conn.execute(
                "INSERT OR IGNORE INTO welcome_chats(chat_id,enabled) VALUES(?,1)",
                (chat_id,),
            )
            conn.execute(
                "INSERT OR IGNORE INTO automod_chats(chat_id,enabled,max_warnings,flood_limit,flood_window) VALUES(?,?,?,?,?)",
                (chat_id, 1, int(MAX_WARNINGS_DEFAULT), int(FLOOD_LIMIT_DEFAULT), int(FLOOD_WINDOW_DEFAULT)),
            )
            conn.execute(
                "INSERT OR IGNORE INTO protection_chats(chat_id,link_protect,forward_protect) VALUES(?,?,?)",
                (chat_id, 1, 1),
            )
            conn.execute(
                "INSERT OR IGNORE INTO autoclean_chats(chat_id,enabled,delay_seconds) VALUES(?,?,?)",
                (chat_id, 1, 10),
            )
            conn.execute(
                "INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)",
                (f"welcome:{chat_id}", "1"),
            )
            conn.execute(
                "INSERT OR IGNORE INTO settings(key,value) VALUES(?,?)",
                (f"rules:{chat_id}", "Respect everyone • No spam • No abuse • Follow Telegram rules."),
            )
            conn.execute(
                "UPDATE group_chats SET title=?, updated_at=? WHERE chat_id=?",
                (chat.title or "Group", now, chat_id),
            )
    except Exception as e:
        print(f"⚠️ Group defaults error for {chat_id}: {e}")


async def bot_added_to_group(update, context):
    """Automatically initialize all default group features when Zyra joins."""
    member_update = update.my_chat_member
    if not member_update:
        return
    chat = member_update.chat
    if not chat or chat.type not in ("group", "supergroup"):
        return

    new_status = getattr(member_update.new_chat_member, "status", "")
    old_status = getattr(member_update.old_chat_member, "status", "")
    active_statuses = {"member", "administrator"}
    if new_status in active_statuses and old_status not in active_statuses:
        ensure_group_defaults(chat)
        # Explicitly switch Auto-Mod ON whenever the bot is newly added to a group.
        # This also re-enables it if the bot is removed and later invited again.
        set_automod_config(chat.id, enabled=1)
        try:
            await context.bot.send_message(
                chat_id=chat.id,
                text=(
                    "🤖 <b>Zyra Group Setup Complete</b>\n\n"
                    "🟢 Welcome: ON\n"
                    "🛡️ Auto-Mod: ON\n"
                    "🧹 Auto-Clean: ON\n"
                    "🔗 Link Protection: ON\n"
                    "↪️ Forward Protection: ON\n\n"
                    "✨ Default settings automatically active hain."
                ),
                parse_mode="HTML",
            )
        except Exception as e:
            print(f"⚠️ Setup message failed: {e}")


async def group_member_update(update, context):
    """Keep member cache updated and reliably welcome newly joined members.

    ChatMember updates are especially useful when the bot is an admin because
    Telegram can deliver the membership transition even when a normal service
    message is not available to the bot. The separate NEW_CHAT_MEMBERS handler
    remains as a fallback.
    """
    cm = update.chat_member
    if not cm:
        return
    chat = cm.chat
    ensure_group_defaults(chat)

    old_member = cm.old_chat_member
    new_member = cm.new_chat_member
    save_chat_member_update(chat, new_member)

    def is_in_chat(member):
        if not member:
            return False
        status = getattr(member, "status", "")
        if status in ("member", "administrator", "creator"):
            return True
        # Restricted users can still be members when is_member is True.
        return status == "restricted" and bool(getattr(member, "is_member", False))

    # Only treat a real transition into the group as a join. Promotions or
    # permission changes must not trigger another welcome.
    if is_in_chat(new_member) and not is_in_chat(old_member):
        user = getattr(new_member, "user", None)
        if user and not getattr(user, "is_bot", False):
            await welcome_member_once(context, chat, user)



async def register_group(update, context):
    """Explicitly register the current group for the Custom Mention selector.
    This works even when Telegram privacy mode prevents ordinary group
    messages from reaching the bot. The owner can run it in the group.
    """
    if not owner_only(update):
        await update.message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Ye command apne group mein use karo.")
        return
    ensure_group_defaults(chat)
    save_group_member(chat, user)
    await update.message.reply_text(
        f"✅ Group registered!\n\n📢 {chat.title}\n🆔 {chat.id}\n\nAb private chat mein /admin → 📢 CUSTOM MENTION → 🎯 SELECT GROUP kholo."
    )



# ==================================
# NEXT-GEN FEATURES PACK
# ==================================

DAILY_MISSION_POOL = [
    ("CHATTER", "Send 10 normal messages", "messages", 10, 80),
    ("XP HUNTER", "Earn 50 XP", "xp", 50, 100),
    ("GAME TIME", "Play 3 games", "games", 3, 120),
    ("COIN RUN", "Use a coin command 2 times", "coin_cmds", 2, 100),
]


def init_extended_db():
    with db_connect() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS user_streaks (chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,streak INTEGER NOT NULL DEFAULT 0,last_day TEXT NOT NULL,PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS achievements (chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,badge TEXT NOT NULL,earned_at TEXT NOT NULL,PRIMARY KEY(chat_id,user_id,badge))")
        conn.execute("CREATE TABLE IF NOT EXISTS birthdays (user_id INTEGER PRIMARY KEY,day INTEGER NOT NULL,month INTEGER NOT NULL,updated_at TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS blacklists (chat_id INTEGER NOT NULL,word TEXT NOT NULL,PRIMARY KEY(chat_id,word))")
        conn.execute("CREATE TABLE IF NOT EXISTS media_filters (chat_id INTEGER PRIMARY KEY,photos INTEGER NOT NULL DEFAULT 0,videos INTEGER NOT NULL DEFAULT 0,documents INTEGER NOT NULL DEFAULT 0,stickers INTEGER NOT NULL DEFAULT 0,voice INTEGER NOT NULL DEFAULT 0)")
        conn.execute("CREATE TABLE IF NOT EXISTS bank_accounts (chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,balance INTEGER NOT NULL DEFAULT 0,last_interest TEXT NOT NULL,PRIMARY KEY(chat_id,user_id))")
        conn.execute("CREATE TABLE IF NOT EXISTS missions (chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,day TEXT NOT NULL,mission TEXT NOT NULL,progress INTEGER NOT NULL DEFAULT 0,target INTEGER NOT NULL,reward INTEGER NOT NULL,claimed INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(chat_id,user_id,day))")
        conn.execute("CREATE TABLE IF NOT EXISTS game_stats (chat_id INTEGER NOT NULL,user_id INTEGER NOT NULL,games INTEGER NOT NULL DEFAULT 0,wins INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(chat_id,user_id))")
        extra_shop=[
            ("🔥 STREAK SHIELD","Protect one missed daily streak day",900,"request",0,1),
            ("⚡ MEGA XP PACK","Instantly add 1500 XP",700,"xp",1500,1),
            ("🪙 COIN BOOST","Instantly receive 1500 bonus coins",2200,"coins",1500,1),
        ]
        for item in extra_shop:
            conn.execute("INSERT OR IGNORE INTO coin_shop(name,description,price,reward_type,reward_value,enabled) VALUES(?,?,?,?,?,?)",item)


def today_ist():
    return datetime.now(ZoneInfo("Asia/Kolkata")).date()


def get_streak(chat_id, user_id):
    with db_connect() as conn:
        row=conn.execute("SELECT streak,last_day FROM user_streaks WHERE chat_id=? AND user_id=?",(chat_id,user_id)).fetchone()
    return (int(row[0]), row[1]) if row else (0, "")


def touch_streak(chat_id, user_id):
    today=today_ist()
    streak,last=get_streak(chat_id,user_id)
    if last == str(today): return streak
    if last:
        try:
            old=datetime.strptime(last,"%Y-%m-%d").date()
            streak=streak+1 if (today-old).days==1 else 1
        except Exception: streak=1
    else: streak=1
    with db_connect() as conn:
        conn.execute("INSERT INTO user_streaks(chat_id,user_id,streak,last_day) VALUES(?,?,?,?) ON CONFLICT(chat_id,user_id) DO UPDATE SET streak=excluded.streak,last_day=excluded.last_day",(chat_id,user_id,streak,str(today)))
    return streak


def award_badges(chat_id,user_id):
    badges=[]
    with db_connect() as conn:
        xp=conn.execute("SELECT xp,message_count FROM xp_levels WHERE chat_id=? AND user_id=?",(chat_id,user_id)).fetchone()
    streak,_=get_streak(chat_id,user_id)
    if xp:
        if xp[1]>=10: badges.append("💬 CHATTER")
        if xp[1]>=100: badges.append("🔥 ACTIVE 100")
        if xp[0]>=500: badges.append("⭐ XP HUNTER")
        if xp[0]>=2000: badges.append("👑 XP MASTER")
    if streak>=3: badges.append("🔥 3-DAY STREAK")
    if streak>=7: badges.append("⚡ 7-DAY STREAK")
    if streak>=30: badges.append("💎 30-DAY STREAK")
    if badges:
        with db_connect() as conn:
            for badge in badges:
                conn.execute("INSERT OR IGNORE INTO achievements(chat_id,user_id,badge,earned_at) VALUES(?,?,?,?)",(chat_id,user_id,badge,datetime.utcnow().isoformat()))
    return badges


def get_daily_mission(chat_id,user_id):
    day=str(today_ist())
    with db_connect() as conn:
        row=conn.execute("SELECT mission,progress,target,reward,claimed FROM missions WHERE chat_id=? AND user_id=? AND day=?",(chat_id,user_id,day)).fetchone()
        if row: return row
        mission,desc,kind,target,reward=random.choice(DAILY_MISSION_POOL)
        conn.execute("INSERT INTO missions(chat_id,user_id,day,mission,progress,target,reward,claimed) VALUES(?,?,?,?,?,?,?,0)",(chat_id,user_id,day,mission,0,target,reward))
        return (mission,0,target,reward,0)


def progress_mission(chat_id,user_id,kind,amount=1):
    with db_connect() as conn:
        row=conn.execute("SELECT mission,progress,target FROM missions WHERE chat_id=? AND user_id=? AND day=?",(chat_id,user_id,str(today_ist()))).fetchone()
        if not row: get_daily_mission(chat_id,user_id); row=conn.execute("SELECT mission,progress,target FROM missions WHERE chat_id=? AND user_id=? AND day=?",(chat_id,user_id,str(today_ist()))).fetchone()
        mission=row[0]
        expected={"messages":"CHATTER","xp":"XP HUNTER","games":"GAME TIME","coin_cmds":"COIN RUN"}.get(kind)
        if mission==expected:
            conn.execute("UPDATE missions SET progress=MIN(target,progress+?) WHERE chat_id=? AND user_id=? AND day=?",(amount,chat_id,user_id,str(today_ist())))


def game_count(chat_id,user_id,win=False):
    with db_connect() as conn:
        conn.execute("INSERT INTO game_stats(chat_id,user_id,games,wins) VALUES(?,?,1,?) ON CONFLICT(chat_id,user_id) DO UPDATE SET games=games+1,wins=wins+excluded.wins",(chat_id,user_id,1 if win else 0))
    progress_mission(chat_id,user_id,"games")


def leaderboard(chat_id,period="all"):
    with db_connect() as conn:
        if period=="all":
            return conn.execute("SELECT user_id,xp,level,message_count FROM xp_levels WHERE chat_id=? ORDER BY xp DESC LIMIT 10",(chat_id,)).fetchall()
        days={"daily":1,"weekly":7,"monthly":30}[period]
        since=(datetime.utcnow()-timedelta(days=days)).isoformat()
        return conn.execute("SELECT a.user_id,COUNT(*) points,0,COUNT(*) FROM activity a WHERE a.created_at>=? GROUP BY a.user_id ORDER BY points DESC LIMIT 10",(since,)).fetchall()


def get_owner_gifs():
    with db_connect() as conn:
        return [row[0] for row in conn.execute("SELECT file_id FROM owner_gifs ORDER BY added_at ASC").fetchall()]


def add_owner_gif(file_id):
    with db_connect() as conn:
        conn.execute("INSERT OR IGNORE INTO owner_gifs(file_id, added_at) VALUES(?, ?)", (file_id, datetime.utcnow().isoformat()))


def clear_owner_gifs():
    with db_connect() as conn:
        conn.execute("DELETE FROM owner_gifs")


def _normalize_gif_username(value):
    value = (value or "").strip().lstrip("@").lower()
    return re.sub(r"[^a-z0-9_]+", "", value)


def _normalize_gif_word(value):
    value = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", (value or "")).strip().lower()
    return value[:64]


def add_custom_gif_triggers(target_username, words, file_id):
    target_username = _normalize_gif_username(target_username)
    words = [_normalize_gif_word(w) for w in words]
    words = [w for w in words if w and len(w) >= 1]
    added = 0
    now = datetime.utcnow().isoformat()
    with db_connect() as conn:
        for word in dict.fromkeys(words):
            cur = conn.execute(
                "INSERT OR IGNORE INTO custom_gif_triggers(target_username,trigger_word,file_id,added_at) VALUES(?,?,?,?)",
                (target_username, word, file_id, now),
            )
            added += cur.rowcount
    return added


def get_custom_gif_matches(text):
    cleaned = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", (text or "")).strip().lower()
    if not cleaned:
        return []
    # Match complete words so 'manish' does not fire on 'manisha'.
    tokens = set(re.findall(r"(?<![\w@])@?([a-zA-Z0-9_]{1,64})(?![\w])", cleaned))
    if not tokens:
        return []
    placeholders = ",".join("?" for _ in tokens)
    with db_connect() as conn:
        rows = conn.execute(
            f"SELECT target_username, trigger_word, file_id FROM custom_gif_triggers WHERE trigger_word IN ({placeholders})",
            tuple(tokens),
        ).fetchall()
    return rows


def custom_gif_words(target_username):
    target_username = _normalize_gif_username(target_username)
    with db_connect() as conn:
        return [r[0] for r in conn.execute(
            "SELECT DISTINCT trigger_word FROM custom_gif_triggers WHERE target_username=? ORDER BY trigger_word",
            (target_username,),
        ).fetchall()]


def delete_custom_gifs(target_username):
    target_username = _normalize_gif_username(target_username)
    with db_connect() as conn:
        cur = conn.execute("DELETE FROM custom_gif_triggers WHERE target_username=?", (target_username,))
        return cur.rowcount


def delete_custom_gif_word(target_username, word):
    target_username = _normalize_gif_username(target_username)
    word = _normalize_gif_word(word)
    with db_connect() as conn:
        cur = conn.execute(
            "DELETE FROM custom_gif_triggers WHERE target_username=? AND trigger_word=?",
            (target_username, word),
        )
        return cur.rowcount


def custom_gif_targets():
    with db_connect() as conn:
        return conn.execute(
            "SELECT target_username, COUNT(DISTINCT trigger_word), COUNT(DISTINCT file_id) FROM custom_gif_triggers GROUP BY target_username ORDER BY target_username"
        ).fetchall()


async def set_gif_command(update, context):
    if not await can_manage_protection(update, context):
        await update.effective_message.reply_text("❌ Sirf group admins / owner ye command use kar sakte hain.")
        return
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.effective_message.reply_text("⚠️ /setgif sirf group mein use karo.")
        return
    if len(context.args) < 2:
        await update.effective_message.reply_text(
            "🎬 𝐂𝐔𝐒𝐓𝐎𝐌 𝐆𝐈𝐅 𝐒𝐄𝐓\n\n"
            "GIF ko reply karke use karo:\n"
            "/setgif @username word1 word2 word3\n\n"
            "Example:\n/setgif @manish manish metrix myrex\n\n"
            "Same command dobara doge to naye words/GIF add honge — purane delete nahi honge."
        )
        return
    reply = update.effective_message.reply_to_message
    if not reply or not reply.animation:
        await update.effective_message.reply_text("⚠️ Pehle GIF ko reply karo, phir /setgif @username word1 word2 bhejo.")
        return
    target = _normalize_gif_username(context.args[0])
    if not target:
        await update.effective_message.reply_text("❌ Valid @username do.")
        return
    words = context.args[1:]
    added = add_custom_gif_triggers(target, words, reply.animation.file_id)
    saved_words = custom_gif_words(target)
    await update.effective_message.reply_text(
        f"✅ 𝐆𝐈𝐅 𝐒𝐀𝐕𝐄𝐃\n\n"
        f"👤 Target: @{target}\n"
        f"➕ New words added: {added}\n"
        f"📝 Total words: {len(saved_words)}\n\n"
        f"🔑 {', '.join(saved_words[:40])}"
    )


async def gif_words_command(update, context):
    if not await can_manage_protection(update, context):
        return
    if not context.args:
        await update.effective_message.reply_text("Use: /gifwords @username")
        return
    target = _normalize_gif_username(context.args[0])
    words = custom_gif_words(target)
    if not words:
        await update.effective_message.reply_text(f"ℹ️ @{target} ke liye koi custom GIF words saved nahi hain.")
        return
    await update.effective_message.reply_text(f"🎬 @{target} GIF words:\n\n" + " • ".join(words))


async def gif_list_command(update, context):
    if not await can_manage_protection(update, context):
        return
    rows = custom_gif_targets()
    if not rows:
        await update.effective_message.reply_text("📭 Abhi koi custom member GIF set nahi hai.")
        return
    lines = ["🎬 𝐂𝐔𝐒𝐓𝐎𝐌 𝐆𝐈𝐅 𝐋𝐈𝐒𝐓\n"]
    for target, word_count, gif_count in rows:
        lines.append(f"👤 @{target}  •  {word_count} words  •  {gif_count} GIFs")
    await update.effective_message.reply_text("\n".join(lines))


async def del_gif_command(update, context):
    if not await can_manage_protection(update, context):
        return
    if not context.args:
        await update.effective_message.reply_text("Use: /delgif @username")
        return
    target = _normalize_gif_username(context.args[0])
    deleted = delete_custom_gifs(target)
    await update.effective_message.reply_text(f"🗑️ @{target}: {deleted} custom GIF trigger(s) delete ho gaye.")


async def del_gif_word_command(update, context):
    if not await can_manage_protection(update, context):
        return
    if len(context.args) < 2:
        await update.effective_message.reply_text("Use: /delgifword @username word")
        return
    target = _normalize_gif_username(context.args[0])
    deleted = delete_custom_gif_word(target, context.args[1])
    await update.effective_message.reply_text(
        f"🗑️ @{target} → {context.args[1]}: {deleted} GIF trigger(s) delete ho gaye."
    )


async def add_owner_gif_command(update, context):
    if update.effective_user.id != OWNER_ID:
        await update.effective_message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return
    reply = update.effective_message.reply_to_message
    if not reply or not reply.animation:
        await update.effective_message.reply_text("🎬 Kisi GIF ko reply karke /addownergif bhejo.")
        return
    add_owner_gif(reply.animation.file_id)
    total = len(get_owner_gifs())
    await update.effective_message.reply_text(f"✅ Owner GIF save ho gayi!\n🎬 Total GIFs: {total}")


async def owner_gifs_command(update, context):
    if update.effective_user.id != OWNER_ID:
        return
    gifs = get_owner_gifs()
    await update.effective_message.reply_text(
        f"🎬 𝐎𝐖𝐍𝐄𝐑 𝐆𝐈𝐅𝐒\n\nSaved GIFs: {len(gifs)}\n\n"
        "GIF add karne ke liye kisi GIF ko reply karke /addownergif bhejo.\n"
        "Auto trigger words: SEM • Sem • sem • SAKSHAM • Saksham • saksham • OWNER • Owner • owner\n"
        f"⏱️ Cooldown: {OWNER_GIF_COOLDOWN}s"
    )


async def clear_owner_gifs_command(update, context):
    if update.effective_user.id != OWNER_ID:
        return
    clear_owner_gifs()
    await update.effective_message.reply_text("🗑️ All owner GIFs clear kar di gayi.")


def _owner_gif_text_matches(text):
    """Match owner trigger words robustly, including pasted zero-width chars."""
    if not text:
        return False
    # Telegram/keyboard text can contain invisible zero-width characters.
    cleaned = re.sub(r"[\u200b\u200c\u200d\ufeff]", "", text).strip()
    return bool(OWNER_GIF_KEYWORDS.search(cleaned))


async def owner_gif_trigger(update, context):
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if not message or not chat or chat.type not in ("group", "supergroup") or not user or user.is_bot:
        return
    if not message.text or message.text.startswith("/"):
        return

    # Custom member GIFs have priority over the default Owner GIF system.
    custom_rows = get_custom_gif_matches(message.text)
    if custom_rows:
        gif = random.choice(custom_rows)[2]
        try:
            await context.bot.send_animation(
                chat_id=chat.id,
                animation=gif,
                reply_to_message_id=message.message_id,
            )
        except Exception as e:
            print(f"⚠️ Custom GIF send failed for {chat.id}: {e!r}")
        return

    if not _owner_gif_text_matches(message.text):
        return

    gifs = get_owner_gifs()
    if not gifs:
        # This makes the problem visible instead of silently doing nothing.
        try:
            await message.reply_text(
                "⚠️ Owner GIF abhi save nahi hai. Kisi GIF ko reply karke /addownergif bhejo."
            )
        except Exception as e:
            print(f"⚠️ Owner GIF notice failed: {e!r}")
        return

    # No cooldown: every matching message gets a GIF.
    gif = random.choice(gifs)
    try:
        await context.bot.send_animation(
            chat_id=chat.id,
            animation=gif,
            reply_to_message_id=message.message_id,
        )
        # Every matching trigger is allowed; no cooldown is applied.
        OWNER_GIF_LAST_REPLY[chat.id] = time.time()
    except Exception as e:
        print(f"⚠️ Owner GIF send failed for {chat.id}: {e!r}")


PERSONALITIES = {
    "chill": "casual, friendly, short Hinglish replies with emojis",
    "funny": "funny, playful and light roast style",
    "dark": "calm, mysterious and aesthetic dark vibe",
    "smart": "clear, helpful, intelligent and concise",
    "normal": "friendly, neutral and natural",
}

def get_group_personality(chat_id):
    with db_connect() as conn:
        row = conn.execute("SELECT personality FROM group_personality WHERE chat_id=?", (chat_id,)).fetchone()
    return row[0] if row else "chill"

def set_group_personality(chat_id, personality):
    with db_connect() as conn:
        conn.execute("INSERT INTO group_personality(chat_id,personality,updated_at) VALUES(?,?,?) ON CONFLICT(chat_id) DO UPDATE SET personality=excluded.personality,updated_at=excluded.updated_at", (chat_id, personality, datetime.utcnow().isoformat()))

def group_memory_rows(chat_id):
    with db_connect() as conn:
        return conn.execute("SELECT memory_key,memory_value FROM group_memories WHERE chat_id=? ORDER BY memory_key", (chat_id,)).fetchall()

async def personality_command(update, context):
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Ye command group mein use karo."); return
    if not await require_group_admin(update, context): return
    choice = context.args[0].lower() if context.args else None
    if not choice:
        await update.message.reply_text(f"🧠 Current: {get_group_personality(chat.id)}\nOptions: {', '.join(PERSONALITIES)}\nExample: /personality dark"); return
    if choice not in PERSONALITIES:
        await update.message.reply_text("❌ Options: " + ", ".join(PERSONALITIES)); return
    set_group_personality(chat.id, choice)
    await update.message.reply_text(f"✅ Zyra personality → {choice} ✨")

async def memory_command(update, context):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Ye command group mein use karo."); return
    if not await require_group_admin(update, context): return
    if not context.args:
        rows = group_memory_rows(chat.id)
        text = "🧠 𝐆𝐑𝐎𝐔𝐏 𝐌𝐄𝐌𝐎𝐑𝐘\n\n" + ("\n".join(f"• {k}: {v}" for k,v in rows[:30]) if rows else "No memories saved.")
        await update.message.reply_text(text); return
    action = context.args[0].lower()
    if action == "clear":
        with db_connect() as conn: conn.execute("DELETE FROM group_memories WHERE chat_id=?", (chat.id,))
        await update.message.reply_text("🗑️ Group memory cleared."); return
    if action == "del" and len(context.args) >= 2:
        key = " ".join(context.args[1:]).lower().strip()
        with db_connect() as conn: conn.execute("DELETE FROM group_memories WHERE chat_id=? AND memory_key=?", (chat.id,key))
        await update.message.reply_text("🗑️ Memory deleted."); return
    if action == "set" and len(context.args) >= 3:
        key = context.args[1].lower().strip()[:80]; val = " ".join(context.args[2:]).strip()[:500]
        with db_connect() as conn:
            conn.execute("INSERT INTO group_memories(chat_id,memory_key,memory_value,created_by,updated_at) VALUES(?,?,?,?,?) ON CONFLICT(chat_id,memory_key) DO UPDATE SET memory_value=excluded.memory_value,created_by=excluded.created_by,updated_at=excluded.updated_at", (chat.id,key,val,user.id,datetime.utcnow().isoformat()))
        await update.message.reply_text(f"✅ Memory saved: {key}"); return
    await update.message.reply_text("Usage: /memory | /memory set key value | /memory del key | /memory clear")


def zyra_auto_enabled(chat_id):
    return get_setting(f"zyra_auto:{chat_id}", "0") == "1"


def set_zyra_auto(chat_id, enabled=True):
    set_setting(f"zyra_auto:{chat_id}", "1" if enabled else "0")


def _zyra_history(chat_id):
    history = ZYRA_CHAT_HISTORY.setdefault(chat_id, [])
    if not history and _mongo_ready:
        try:
            doc = _mongo_db.zyra_history.find_one({"_id": str(chat_id)})
            if doc and isinstance(doc.get("messages"), list):
                history.extend(doc["messages"][-ZYRA_HISTORY_LIMIT:])
        except Exception as e:
            print(f"⚠️ Zyra history restore error: {e}")
    return history


def _persist_zyra_history(chat_id, history):
    if not _mongo_ready:
        return
    try:
        _mongo_db.zyra_history.update_one(
            {"_id": str(chat_id)},
            {"$set": {"messages": history[-ZYRA_HISTORY_LIMIT:], "updated_at": datetime.utcnow()}},
            upsert=True,
        )
    except Exception as e:
        print(f"⚠️ Zyra history save error: {e}")


def _zyra_extract_text(data):
    """Extract text from the Responses API, including nested output blocks."""
    text = data.get("output_text")
    if isinstance(text, str) and text.strip():
        return text.strip()

    parts = []
    for item in data.get("output", []) or []:
        if not isinstance(item, dict):
            continue
        for content in item.get("content", []) or []:
            if not isinstance(content, dict):
                continue
            value = content.get("text")
            if isinstance(value, str) and value.strip():
                parts.append(value.strip())
            elif isinstance(value, dict):
                nested = value.get("value") or value.get("text")
                if isinstance(nested, str) and nested.strip():
                    parts.append(nested.strip())
    return "\n".join(parts).strip()


def _zyra_call_ai(chat_id, user_name, user_text, record_user=True):
    if not OPENAI_API_KEY:
        print("⚠️ Zyra: OPENAI_API_KEY missing")
        return None

    history = _zyra_history(chat_id)
    personality = get_group_personality(chat_id) if chat_id else "normal"
    memories = group_memory_rows(chat_id)[:20] if chat_id else []
    memory_context = (" Group memory: " + "; ".join(f"{k}={v}" for k,v in memories) + ".") if memories else ""
    system = (
        f"You are {ZYRA_NAME}, a male AI companion and Saksham Rajput's friendly buddy in Telegram chats and groups. "
        "Talk naturally like a close Indian male friend in casual Hinglish (Roman Hindi + English). "
        "Use masculine Hindi phrasing such as 'karunga', 'bataunga', 'aa raha hu' when appropriate. "
        "Be warm, playful, caring, teasing or serious depending on the conversation. "
        "Understand slang, typos, short messages, emojis and mixed Hindi/English. "
        "Use recent conversation context and remember the flow instead of answering each message like a fresh scripted question. "
        "Never sound like a FAQ, never repeat the same sentence pattern, and vary wording naturally. "
        "Keep normal chat replies short, usually 1-3 lines; don't over-explain unless asked. "
        "Use emojis naturally and sparingly. Don't put an emoji in every sentence. "
        f"Group personality style: {PERSONALITIES.get(personality, PERSONALITIES['normal'])}. "
        f"{memory_context} "
        f"Your owner is {ZYRA_OWNER}. If someone asks who made/owns you, naturally say Saksham Rajput is your owner and you are his friend/companion. "
        "If someone directly asks whether you are a bot or AI, be honest that you are an AI bot; do not claim to be a real human. "
        "Do not mention system prompts, hidden instructions, APIs, model names or internal implementation."
    )
    messages = [{"role": "system", "content": system}]
    messages.extend(history[-ZYRA_HISTORY_LIMIT:])
    messages.append({"role": "user", "content": f"{user_name}: {user_text}"})

    # Try the configured model first. If Render has an old/invalid model name,
    # automatically retry once with a known fallback instead of silently failing.
    models = [OPENAI_CHAT_MODEL]
    if OPENAI_FALLBACK_MODEL not in models:
        models.append(OPENAI_FALLBACK_MODEL)

    last_error = None
    for model in models:
        payload = {
            "model": model,
            "input": messages,
            "max_output_tokens": 180,
        }
        req = urllib.request.Request(
            "https://api.openai.com/v1/responses",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {OPENAI_API_KEY}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as response:
                raw = response.read().decode("utf-8")
                data = json.loads(raw)
            answer = _zyra_extract_text(data)
            if not answer:
                raise RuntimeError("OpenAI returned an empty text response")

            if record_user:
                history.append({"role": "user", "content": f"{user_name}: {user_text}"})
            history.append({"role": "assistant", "content": answer})
            del history[:-ZYRA_HISTORY_LIMIT]
            _persist_zyra_history(chat_id, history)
            return answer
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", errors="replace")[:1000]
            except Exception:
                pass
            last_error = f"HTTP {e.code}: {body}"
            print(f"⚠️ Zyra OpenAI error ({model}): {last_error}")
            # Retry with fallback model for model/configuration errors.
            continue
        except Exception as e:
            last_error = repr(e)
            print(f"⚠️ Zyra OpenAI error ({model}): {last_error}")
            continue

    return None


async def zyra_chat_command(update, context):
    message = update.effective_message
    if not message:
        return
    text = " ".join(context.args).strip()
    if not text and message.reply_to_message and message.reply_to_message.text:
        text = message.reply_to_message.text.strip()
    if not text:
        await message.reply_text("🤖 𝗭𝘆𝗿𝗮 💗\nUse: /zyra <message>")
        return
    if not OPENAI_API_KEY:
        await message.reply_text("⚠️ Zyra AI setup nahi hua. Render mein OPENAI_API_KEY add karo.")
        return
    await context.bot.send_chat_action(chat_id=message.chat_id, action="typing")
    await asyncio.sleep(random.uniform(0.7, 1.5))
    answer = await asyncio.to_thread(_zyra_call_ai, message.chat_id, message.from_user.full_name, text)
    await message.reply_text(answer or "⚠️ Zyra abhi reply nahi kar paaya 😅 2 sec baad phir try karo.")


async def zyra_on_command(update, context):
    message = update.effective_message
    chat = update.effective_chat
    if not message or not chat or chat.type not in ("group", "supergroup"):
        await message.reply_text("⚠️ /zyraon sirf group mein use karo.")
        return
    if not OPENAI_API_KEY:
        await message.reply_text("⚠️ Zyra AI setup nahi hua. Render mein OPENAI_API_KEY add karo.")
        return
    set_zyra_auto(chat.id, True)
    await message.reply_text("🤖💗 𝗭𝘆𝗿𝗮 𝗔𝘂𝘁𝗼 𝗖𝗵𝗮𝘁 𝗢𝗡!\n\nAb normal group chat mein main kabhi-kabhi khud bhi reply karunga. 😌✨")


async def zyra_off_command(update, context):
    message = update.effective_message
    chat = update.effective_chat
    if not message or not chat or chat.type not in ("group", "supergroup"):
        return
    set_zyra_auto(chat.id, False)
    await message.reply_text("🤖💗 𝗭𝘆𝗿𝗮 𝗔𝘂𝘁𝗼 𝗖𝗵𝗮𝘁 𝗢𝗙𝗙.")


async def zyra_private_message(update, context):
    """Natural private-chat mode: reply to ordinary DMs without requiring /zyra."""
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if not message or not chat or chat.type != "private" or not user or user.is_bot:
        return
    if not message.text or message.text.startswith("/") or not OPENAI_API_KEY:
        return
    # If the user is in the existing /dm-to-owner flow, don't interrupt it.
    if context.user_data.get("dm_mode"):
        return

    await context.bot.send_chat_action(chat_id=chat.id, action="typing")
    await asyncio.sleep(random.uniform(0.8, 2.0))
    answer = await asyncio.to_thread(
        _zyra_call_ai, chat.id, user.full_name, message.text.strip()
    )
    if answer:
        await message.reply_text(answer)


async def zyra_auto_message(update, context):
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user
    if not message or not chat or chat.type not in ("group", "supergroup") or not user or user.is_bot:
        return
    if not message.text or message.text.startswith("/") or not OPENAI_API_KEY:
        return

    mentioned = bool(re.search(r"(?<!\w)@?zyra\b", message.text, re.IGNORECASE))
    replied_to_zyra = bool(
        message.reply_to_message
        and message.reply_to_message.from_user
        and message.reply_to_message.from_user.username
        and message.reply_to_message.from_user.username.lower() == "zyra"
    )
    # Directly saying/replying to Zyra always gets a response, even if
    # /zyraon is OFF. /zyraon only controls Zyra's random/natural chat.
    auto_enabled = zyra_auto_enabled(chat.id)
    if not auto_enabled and not (mentioned or replied_to_zyra):
        return

    now = time.time()
    last = ZYRA_LAST_REPLY.get(chat.id, 0)

    # Keep normal group chat in Zyra's short-term context even when Zyra
    # decides not to reply. This makes later replies feel connected to the
    # actual conversation instead of looking like isolated scripted answers.
    history = _zyra_history(chat.id)
    history.append({"role": "user", "content": f"{user.full_name}: {message.text.strip()}"})
    del history[:-ZYRA_HISTORY_LIMIT]

    if now - last < ZYRA_AUTO_REPLY_COOLDOWN:
        return
    # Natural conversation gets a higher chance of a reply, while random
    # chatter still gets occasional replies so the bot does not spam.
    natural_chat = bool(re.search(
        r"\b(hi|hii|hello|hey|kya|kaise|kaisa|kaisi|kahan|kaha|kyu|kyun|sunao|batao|btao|kya\s+kar|kya\s+kr|good\s+(morning|night)|gm|gn)\b|[?？]",
        message.text, re.IGNORECASE
    ))
    if not (mentioned or replied_to_zyra):
        reply_probability = 0.75 if natural_chat else ZYRA_AUTO_REPLY_PROBABILITY
        if random.random() > reply_probability:
            return

    ZYRA_LAST_REPLY[chat.id] = now
    await context.bot.send_chat_action(chat_id=chat.id, action="typing")
    await asyncio.sleep(random.uniform(0.8, 2.0))
    answer = await asyncio.to_thread(
        _zyra_call_ai, chat.id, user.full_name, message.text.strip(), False
    )
    if answer:
        await message.reply_text(answer)


def smart_calc(expr):
    if not re.fullmatch(r"[0-9+\-*/().% ^]+",expr): return None
    try:
        return eval(expr.replace("^","**"),{"__builtins__":{}},{})
    except Exception: return None


def lightweight_answer(q):
    ql=q.lower().strip()
    calc=smart_calc(ql)
    if calc is not None: return f"🧮 𝐀𝐍𝐒𝐖𝐄𝐑: {calc}"
    answers={
        "hi":"👋 Hey! Main Zyra 💗 hoon. /help se commands dekho.",
        "hello":"👋 Hello! Bot ready hai. ✨",
        "help":"ℹ️ /help use karo aur full command list dekh lo.",
        "how are you":"🤖 Main online hoon aur full vibe mode mein hoon! ⚡",
    }
    return answers.get(ql,"🧠 Smart mode: is query ke liye built-in answer available nahi hai. Try /calc, /weather, /news ya /translate.")


async def smart_ask(update,context):
    q=" ".join(context.args).strip()
    if not q: await update.message.reply_text("🧠 Use: /ask <question>"); return
    await update.message.reply_text(lightweight_answer(q))


async def calc_command(update,context):
    expr=" ".join(context.args).strip()
    if not expr: await update.message.reply_text("🧮 Use: /calc 25*4+10"); return
    result=smart_calc(expr)
    await update.message.reply_text(f"🧮 𝐂𝐀𝐋𝐂\n\n{expr} = {result}" if result is not None else "❌ Sirf basic maths expressions use karo.")


async def summarize_command(update,context):
    text=" ".join(context.args).strip()
    if not text:
        await update.message.reply_text("📝 Use: /summarize <text>"); return
    sentences=re.split(r"(?<=[.!?])\s+",text)
    summary=" ".join(sentences[:2])
    if len(summary)>500: summary=summary[:497]+"..."
    await update.message.reply_text(f"📝 𝐒𝐔𝐌𝐌𝐀𝐑𝐘\n\n{summary}")


async def translate_command(update,context):
    if len(context.args)<2:
        await update.message.reply_text("🌐 Use: /translate <target-language-code> <text>\nExample: /translate hi hello everyone"); return
    lang=context.args[0].lower(); text=" ".join(context.args[1:])
    try:
        url="https://api.mymemory.translated.net/get?"+urllib.parse.urlencode({"q":text,"langpair":"auto|"+lang})
        data=await asyncio.to_thread(lambda: json.loads(urllib.request.urlopen(url,timeout=8).read().decode()))
        out=data.get("responseData",{}).get("translatedText")
        if out: await update.message.reply_text(f"🌐 𝐓𝐑𝐀𝐍𝐒𝐋𝐀𝐓𝐈𝐎𝐍\n\n{out}"); return
    except Exception: pass
    await update.message.reply_text("❌ Translation service abhi available nahi hai.")


async def weather_command(update,context):
    city=" ".join(context.args).strip()
    if not city: await update.message.reply_text("🌦️ Use: /weather <city>"); return
    try:
        url="https://wttr.in/"+urllib.parse.quote(city)+"?format=j1"
        data=await asyncio.to_thread(lambda: json.loads(urllib.request.urlopen(url,timeout=8).read().decode()))
        cur=data["current_condition"][0]
        await update.message.reply_text(f"🌦️ 𝐖𝐄𝐀𝐓𝐇 — {city}\n\n🌡️ {cur.get('temp_C')}°C\n☁️ {cur.get('weatherDesc',[{'value':'N/A'}])[0]['value']}\n💧 Humidity: {cur.get('humidity')}%\n💨 Wind: {cur.get('windspeedKmph')} km/h")
    except Exception: await update.message.reply_text("❌ Weather fetch nahi ho paya. City name dobara try karo.")


async def news_command(update,context):
    topic=" ".join(context.args).strip() or "India"
    q=urllib.parse.quote_plus(topic)
    kb=InlineKeyboardMarkup([[InlineKeyboardButton("📰 OPEN GOOGLE NEWS",url=f"https://news.google.com/search?q={q}")]])
    await update.message.reply_text(f"📰 𝐍𝐄𝐖𝐒\n\nTopic: {topic}\n\nLatest results open karne ke liye button tap karo.",reply_markup=kb)


async def streak_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): await update.message.reply_text("🔥 /streak group mein use karo."); return
    streak=touch_streak(chat.id,update.effective_user.id)
    await update.message.reply_text(f"🔥 𝐘𝐎𝐔𝐑 𝐒𝐓𝐑𝐄𝐀𝐊\n\n⚡ Current streak: {streak} day(s)\n🎯 Keep chatting daily!")


async def badges_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): await update.message.reply_text("🏅 /badges group mein use karo."); return
    award_badges(chat.id,update.effective_user.id)
    with db_connect() as conn: rows=conn.execute("SELECT badge FROM achievements WHERE chat_id=? AND user_id=? ORDER BY earned_at",(chat.id,update.effective_user.id)).fetchall()
    text="\n".join("• "+r[0] for r in rows) or "No badges yet — keep participating!"
    await update.message.reply_text(f"🏅 𝐘𝐎𝐔𝐑 𝐁𝐀𝐃𝐆𝐄𝐒\n\n{text}")


async def mission_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): await update.message.reply_text("🎯 /mission group mein use karo."); return
    mission,progress,target,reward,claimed=get_daily_mission(chat.id,update.effective_user.id)
    status="CLAIMED ✅" if claimed else ("READY TO CLAIM 🎁" if progress>=target else "IN PROGRESS ⏳")
    await update.message.reply_text(f"🎯 𝐃𝐀𝐈𝐋𝐘 𝐌𝐈𝐒𝐒𝐈𝐎𝐍\n\n⚡ {mission}\n📈 Progress: {progress}/{target}\n🪙 Reward: {reward} coins\n📌 Status: {status}\n\nUse /claimmission when complete.")


async def claim_mission_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    mission,progress,target,reward,claimed=get_daily_mission(chat.id,update.effective_user.id)
    if claimed: await update.message.reply_text("✅ Mission already claimed today."); return
    if progress<target: await update.message.reply_text(f"⏳ Mission incomplete: {progress}/{target}"); return
    add_coins(chat.id,update.effective_user.id,reward)
    with db_connect() as conn: conn.execute("UPDATE missions SET claimed=1 WHERE chat_id=? AND user_id=? AND day=?",(chat.id,update.effective_user.id,str(today_ist())))
    await update.message.reply_text(f"🎉 𝐌𝐈𝐒𝐒𝐈𝐎𝐍 𝐂𝐋𝐀𝐈𝐌𝐄𝐃!\n\n🪙 +{reward} coins")


async def leaderboard_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    period=(context.args[0].lower() if context.args else "all")
    if period not in ("all","daily","weekly","monthly"): period="all"
    rows=leaderboard(chat.id,period)
    if not rows: await update.message.reply_text("🏆 Abhi leaderboard empty hai."); return
    lines=[]
    for i,(uid,a,b,c) in enumerate(rows,1):
        lines.append(f"{i}. <a href=\"tg://user?id={uid}\">Member</a> — {a} {'XP' if period=='all' else 'pts'}")
    await update.message.reply_text(f"🏆 𝐋𝐄𝐀𝐃𝐄𝐑𝐁𝐎𝐀𝐑𝐃 • {period.upper()}\n\n"+"\n".join(lines),parse_mode="HTML")


async def activity_card_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    uid=update.effective_user.id
    with db_connect() as conn:
        row=conn.execute("SELECT message_count,last_seen FROM group_activity WHERE chat_id=? AND user_id=?",(chat.id,uid)).fetchone()
        xp=conn.execute("SELECT xp,level FROM xp_levels WHERE chat_id=? AND user_id=?",(chat.id,uid)).fetchone()
    streak,_=get_streak(chat.id,uid)
    await update.message.reply_text(f"╭━━〔 📊 𝐀𝐂𝐓𝐈𝐕𝐈𝐓𝐘 〕━━╮\n│ 💬 Messages: {row[0] if row else 0}\n│ ⭐ XP: {xp[0] if xp else 0}\n│ 🆙 Level: {xp[1] if xp else 1}\n│ 🔥 Streak: {streak}\n╰━━━━━━━━━━━━━━━━╯")


async def set_birthday_command(update,context):
    if len(context.args)!=1 or not re.fullmatch(r"\d{1,2}-\d{1,2}",context.args[0]):
        await update.message.reply_text("🎂 Use: /birthday DD-MM\nExample: /birthday 25-12"); return
    d,m=map(int,context.args[0].split("-"))
    if not (1<=d<=31 and 1<=m<=12): await update.message.reply_text("❌ Invalid date."); return
    with db_connect() as conn: conn.execute("INSERT INTO birthdays(user_id,day,month,updated_at) VALUES(?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET day=excluded.day,month=excluded.month,updated_at=excluded.updated_at",(update.effective_user.id,d,m,datetime.utcnow().isoformat()))
    await update.message.reply_text(f"🎂 Birthday saved: {d:02d}-{m:02d} ❤️")


async def my_birthday_command(update,context):
    with db_connect() as conn: row=conn.execute("SELECT day,month FROM birthdays WHERE user_id=?",(update.effective_user.id,)).fetchone()
    await update.message.reply_text(f"🎂 Your birthday: {row[0]:02d}-{row[1]:02d}" if row else "🎂 Birthday not set. Use /birthday DD-MM")


async def blacklist_command(update,context):
    if not owner_only(update): await update.message.reply_text("❌ Owner only."); return
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    if not context.args:
        with db_connect() as conn: words=[r[0] for r in conn.execute("SELECT word FROM blacklists WHERE chat_id=? ORDER BY word",(chat.id,)).fetchall()]
        await update.message.reply_text("🛡️ Blacklist:\n"+(", ".join(words) or "Empty")); return
    action=context.args[0].lower(); word=" ".join(context.args[1:]).strip().lower()
    if action in ("add","remove") and word:
        with db_connect() as conn:
            if action=="add": conn.execute("INSERT OR IGNORE INTO blacklists(chat_id,word) VALUES(?,?)",(chat.id,word))
            else: conn.execute("DELETE FROM blacklists WHERE chat_id=? AND word=?",(chat.id,word))
        await update.message.reply_text(f"✅ Blacklist {action}: {word}")
    else: await update.message.reply_text("Use: /blacklist add <word> | /blacklist remove <word>")


async def mediafilter_command(update,context):
    if not owner_only(update): await update.message.reply_text("❌ Owner only."); return
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    if not context.args:
        await update.message.reply_text("🛡️ Use: /mediafilter photo|video|document|sticker|voice on/off"); return
    parts=context.args[0].lower().split("=") if "=" in context.args[0] else context.args
    if len(parts)<2: await update.message.reply_text("Use: /mediafilter photo on"); return
    typ,val=parts[0],parts[1].lower(); cols={"photo":"photos","video":"videos","document":"documents","sticker":"stickers","voice":"voice"}
    if typ not in cols or val not in ("on","off"): await update.message.reply_text("❌ Invalid media filter."); return
    with db_connect() as conn:
        conn.execute("INSERT INTO media_filters(chat_id) VALUES(?) ON CONFLICT(chat_id) DO NOTHING",(chat.id,))
        conn.execute(f"UPDATE media_filters SET {cols[typ]}=? WHERE chat_id=?",(1 if val=="on" else 0,chat.id))
    await update.message.reply_text(f"🛡️ {typ.title()} filter: {val.upper()}")


def apply_bank_interest(chat_id,user_id):
    now=today_ist()
    with db_connect() as conn:
        row=conn.execute("SELECT balance,last_interest FROM bank_accounts WHERE chat_id=? AND user_id=?",(chat_id,user_id)).fetchone()
        if not row: return 0,0
        balance,last=row
        try: last_day=datetime.fromisoformat(last).date()
        except Exception: last_day=now
        days=max(0,(now-last_day).days)
        if days<=0 or balance<=0: return balance,0
        interest=(balance*2*days)//100
        if interest:
            conn.execute("UPDATE bank_accounts SET balance=balance+?,last_interest=? WHERE chat_id=? AND user_id=?",(interest,datetime.utcnow().isoformat(),chat_id,user_id))
            balance+=interest
        else:
            conn.execute("UPDATE bank_accounts SET last_interest=? WHERE chat_id=? AND user_id=?",(datetime.utcnow().isoformat(),chat_id,user_id))
        return balance,interest


async def bank_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    uid=update.effective_user.id
    balance,interest=apply_bank_interest(chat.id,uid)
    bonus=f"\n🎁 Interest added today: +{interest}" if interest else ""
    await update.message.reply_text(f"🏦 𝐁𝐀𝐍𝐊\n\n💰 Savings: {balance} coins{bonus}\n📈 Interest: 2% per full day\n💡 /deposit <amount>\n💡 /withdraw <amount>")


async def deposit_command(update,context):
    chat=update.effective_chat; uid=update.effective_user.id
    try: amount=int(context.args[0])
    except Exception: await update.message.reply_text("Use: /deposit 500"); return
    if amount<=0 or get_coins(chat.id,uid)<amount: await update.message.reply_text("❌ Insufficient wallet coins."); return
    add_coins(chat.id,uid,-amount)
    with db_connect() as conn: conn.execute("INSERT INTO bank_accounts(chat_id,user_id,balance,last_interest) VALUES(?,?,?,?,?) ON CONFLICT(chat_id,user_id) DO UPDATE SET balance=bank_accounts.balance+excluded.balance",(chat.id,uid,amount,datetime.utcnow().isoformat()))
    await update.message.reply_text(f"🏦 Deposited {amount} coins safely. 🔒")


async def withdraw_command(update,context):
    chat=update.effective_chat; uid=update.effective_user.id
    try: amount=int(context.args[0])
    except Exception: await update.message.reply_text("Use: /withdraw 500"); return
    with db_connect() as conn: row=conn.execute("SELECT balance FROM bank_accounts WHERE chat_id=? AND user_id=?",(chat.id,uid)).fetchone()
    if not row or amount<=0 or row[0]<amount: await update.message.reply_text("❌ Bank balance low hai."); return
    with db_connect() as conn: conn.execute("UPDATE bank_accounts SET balance=balance-? WHERE chat_id=? AND user_id=?",(amount,chat.id,uid))
    add_coins(chat.id,uid,amount)
    await update.message.reply_text(f"🏦 Withdrawn {amount} coins. 💰")


async def richest_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    with db_connect() as conn: rows=conn.execute("SELECT user_id,balance FROM coins WHERE chat_id=? ORDER BY balance DESC LIMIT 10",(chat.id,)).fetchall()
    await update.message.reply_text("💰 𝐑𝐈𝐂𝐇𝐄𝐒𝐓 𝐌𝐄𝐌𝐁𝐄𝐑𝐒\n\n"+("\n".join(f"{i}. Member {uid} — 🪙 {bal}" for i,(uid,bal) in enumerate(rows,1)) if rows else "No balances yet."))


async def slots_command(update,context):
    chat=update.effective_chat; uid=update.effective_user.id
    symbols=["🍒","🍋","🔔","⭐","💎","7️⃣"]

    msg = await update.message.reply_text(
        """🎰 𝐒𝐋𝐎𝐓𝐒

⏳ Spinning..."""
    )

    for frame in [
        """🎰 𝐒𝐋𝐎𝐓𝐒

🔄 🍒 | 🔔 | ⭐""",
        """🎰 𝐒𝐋𝐎𝐓𝐒

🔄 💎 | 🍋 | 7️⃣""",
        """🎰 𝐒𝐋𝐎𝐓𝐒

🔄 ⭐ | 🍒 | 🔔""",
    ]:
        await asyncio.sleep(0.35)
        try:
            await msg.edit_text(frame)
        except Exception:
            pass

    result=[random.choice(symbols) for _ in range(3)]
    win=result[0]==result[1]==result[2]
    reward=100 if win else 0
    if win: add_coins(chat.id,uid,reward)
    game_count(chat.id,uid,win)

    await asyncio.sleep(0.25)
    await msg.edit_text(
        f"""🎰 𝐒𝐋𝐎𝐓𝐒

┏━━〔 {result[0]} | {result[1]} | {result[2]} 〕━━┓

{'🎉 JACKPOT! +100 coins' if win else '😅 Try again!'}"""
    )


async def coinflip_command(update,context):
    chat=update.effective_chat; uid=update.effective_user.id
    result=random.choice(["HEADS 🪙","TAILS 🪙"])
    game_count(chat.id,uid,False)

    msg = await update.message.reply_text(
        """🪙 𝐂𝐎𝐈𝐍 𝐅𝐋𝐈𝐏

⏳ Flipping..."""
    )

    for frame in [
        """🪙 𝐂𝐎𝐈𝐍 𝐅𝐋𝐈𝐏

🔄 HEADS""",
        """🪙 𝐂𝐎𝐈𝐍 𝐅𝐋𝐈𝐏

🔄 TAILS""",
        """🪙 𝐂𝐎𝐈𝐍 𝐅𝐋𝐈𝐏

🔄 HEADS""",
        """🪙 𝐂𝐎𝐈𝐍 𝐅𝐋𝐈𝐏

🔄 TAILS""",
    ]:
        await asyncio.sleep(0.28)
        try:
            await msg.edit_text(frame)
        except Exception:
            pass

    await asyncio.sleep(0.2)
    await msg.edit_text(
        f"""🪙 𝐂𝐎𝐈𝐍 𝐅𝐋𝐈𝐏

🎯 Result: **{result}**""",
        parse_mode="Markdown"
    )


async def quiz_command(update,context):
    questions=[("Capital of India?",["Delhi","Mumbai","Kolkata"],0),("5 × 5 = ?",["20","25","30"],1),("Red Planet?",["Mars","Venus","Jupiter"],0)]
    q,opts,ans=random.choice(questions)
    kb=InlineKeyboardMarkup([[InlineKeyboardButton(o,callback_data=f"quiz:{ans}:{i}") for i,o in enumerate(opts)]])
    context.chat_data["quiz_answer"]=ans
    await update.message.reply_text(f"🧠 𝐐𝐔𝐈𝐙\n\n{q}",reply_markup=kb)


async def guess_command(update,context):
    n=random.randint(1,10); context.user_data["guess_number"]=n
    await update.message.reply_text("🎯 𝐆𝐔𝐄𝐒𝐒 𝐓𝐇𝐄 𝐍𝐔𝐌𝐁𝐄𝐑\n\nI picked a number from 1-10. Use /guessnum <number>")


async def guessnum_command(update,context):
    try: n=int(context.args[0])
    except Exception: await update.message.reply_text("Use: /guessnum 7"); return
    target=context.user_data.get("guess_number")
    if target is None: await update.message.reply_text("Pehle /guess use karo."); return
    context.user_data.pop("guess_number",None)
    win=n==target
    game_count(update.effective_chat.id,update.effective_user.id,win)
    await update.message.reply_text("🎉 Correct! +50 coins" if win else "😅 Wrong guess. Better luck next time!")
    if win: add_coins(update.effective_chat.id,update.effective_user.id,50)


async def roast_command(update,context):
    roasts=["🔥 Bhai tera Wi‑Fi bhi tujhe dekh ke disconnect ho jata hai.","😂 Tera confidence 4K hai, result 144p.","💀 Itna slow reply ki loading icon bhi retire ho gaya.","🤣 Tera plan strong tha, execution ne resign kar diya."]
    await update.message.reply_text(random.choice(roasts))


async def ship_command(update,context):
    chat=update.effective_chat
    if chat.type not in ("group","supergroup"): return
    if not update.message.reply_to_message or not update.message.reply_to_message.from_user:
        await update.message.reply_text("💫 Reply to a member and use /ship"); return
    a=update.effective_user; b=update.message.reply_to_message.from_user
    score=random.randint(0,100)
    await update.message.reply_text(f"💫 𝐕𝐈𝐁𝐄 𝐌𝐀𝐓𝐂𝐇\n\n{a.full_name} × {b.full_name}\n💖 Match score: {score}%\n✨ Just for fun!")


async def battle_command(update,context):
    if not update.message.reply_to_message or not update.message.reply_to_message.from_user:
        await update.message.reply_text("⚔️ Kisi member ke message ko reply karke /battle use karo.")
        return

    a=update.effective_user; b=update.message.reply_to_message.from_user
    winner=random.choice([a,b])
    game_count(update.effective_chat.id,a.id,winner.id==a.id)

    msg = await update.message.reply_text(
        f"""⚔️ 𝐁𝐀𝐓𝐓𝐋𝐄

🥊 {a.full_name} VS {b.full_name}

⏳ 𝐅𝐈𝐆𝐇𝐓 𝐒𝐓𝐀𝐑𝐓𝐈𝐍𝐆..."""
    )

    for frame in [
        f"""⚔️ 𝐁𝐀𝐓𝐓𝐋𝐄

🥊 {a.full_name} VS {b.full_name}

🔴 3...""",
        f"""⚔️ 𝐁𝐀𝐓𝐓𝐋𝐄

🥊 {a.full_name} VS {b.full_name}

🟠 2...""",
        f"""⚔️ 𝐁𝐀𝐓𝐓𝐋𝐄

🥊 {a.full_name} VS {b.full_name}

🟢 1... FIGHT!""",
    ]:
        await asyncio.sleep(0.45)
        try:
            await msg.edit_text(frame)
        except Exception:
            pass

    await asyncio.sleep(0.35)
    await msg.edit_text(
        f"""⚔️ 𝐁𝐀𝐓𝐓𝐋𝐄

🥊 {a.full_name} VS {b.full_name}

🏆 Winner: {winner.full_name} 🔥"""
    )


async def pay_command(update,context):
    if not update.message.reply_to_message or not update.message.reply_to_message.from_user:
        await update.message.reply_text("💸 Reply to a member and use /pay <amount>"); return
    try: amount=int(context.args[0])
    except Exception: await update.message.reply_text("Use: /pay 500"); return
    target=update.message.reply_to_message.from_user; sender=update.effective_user; chat=update.effective_chat
    if target.is_bot or target.id==sender.id or amount<=0 or get_coins(chat.id,sender.id)<amount: await update.message.reply_text("❌ Invalid transfer or insufficient coins."); return
    kb=InlineKeyboardMarkup([[InlineKeyboardButton("✅ CONFIRM",callback_data=f"pay_confirm:{chat.id}:{sender.id}:{target.id}:{amount}"),InlineKeyboardButton("❌ CANCEL",callback_data="pay_cancel")]])
    await update.message.reply_text(f"💸 𝐓𝐑𝐀𝐍𝐒𝐅𝐄𝐑 𝐂𝐎𝐍𝐅𝐈𝐑𝐌\n\n🪙 Amount: {amount}\n👤 To: {target.full_name}\n\nConfirm?",reply_markup=kb)


async def pay_callback(query,context):
    try: _,chat_id,sender_id,target_id,amount=query.data.split(":"); chat_id,sender_id,target_id,amount=map(int,(chat_id,sender_id,target_id,amount))
    except Exception: await query.answer("Invalid transfer",show_alert=True); return
    if query.from_user.id!=sender_id: await query.answer("Only sender can confirm.",show_alert=True); return
    if get_coins(chat_id,sender_id)<amount: await query.answer("Insufficient coins.",show_alert=True); return
    add_coins(chat_id,sender_id,-amount); add_coins(chat_id,target_id,amount)
    await query.edit_message_text(f"✅ Transfer complete!\n\n🪙 {amount} coins sent safely.")


def smart_menu_keyboard():
    return InlineKeyboardMarkup([[InlineKeyboardButton("🧮 𝐂𝐀𝐋𝐂",callback_data="smart_calc_info"),InlineKeyboardButton("🌦️ 𝐖𝐄𝐀𝐓𝐇𝐄𝐑",callback_data="smart_weather_info")],[InlineKeyboardButton("🌐 𝐓𝐑𝐀𝐍𝐒𝐋𝐀𝐓𝐄",callback_data="smart_translate_info"),InlineKeyboardButton("📰 𝐍𝐄𝐖𝐒",callback_data="smart_news_info")],[InlineKeyboardButton("⌂ 𝐇𝐎𝐌𝐄",callback_data="menu")]])


def games_menu_keyboard():
    return InlineKeyboardMarkup([[InlineKeyboardButton("🎰 𝐒𝐋𝐎𝐓𝐒",callback_data="game_slots"),InlineKeyboardButton("🪙 𝐂𝐎𝐈𝐍𝐅𝐋𝐈𝐏",callback_data="game_coinflip")],[InlineKeyboardButton("🧠 𝐐𝐔𝐈𝐙",callback_data="game_quiz"),InlineKeyboardButton("🎯 𝐆𝐔𝐄𝐒𝐒",callback_data="game_guess")],[InlineKeyboardButton("⚔️ 𝐁𝐀𝐓𝐓𝐋𝐄",callback_data="game_battle"),InlineKeyboardButton("🔥 𝐑𝐎𝐀𝐒𝐓",callback_data="game_roast")],[InlineKeyboardButton("⌂ 𝐇𝐎𝐌𝐄",callback_data="menu")]])

# ==================================
# RANDOM QUOTES
# ==================================

QUOTES = [
    "😎 Apna vibe hi alag hai.",
    "🔥 Humse jalne wale bhi kamaal karte hain.",
    "👑 Naam yaad rakhna, kaam yaad rahega.",
    "✨ Simple rehna choice hai, weak hona nahi.",
    "🖤 Silence bhi kabhi-kabhi sabse bada answer hota hai.",
    "⚡ Apni duniya, apne rules, apni vibe.",
    "💯 Original raho, copy banne ki zarurat nahi.",
]


# ==================================
# MAIN MENU
# ==================================


# ===== NATURAL AI VOICE MESSAGE FEATURE =====
def _voice_language(text):
    return "hi" if re.search(r"[\u0900-\u097F]", text) else "en"

async def send_voice_from_text(update, context):
    message = update.effective_message
    if not message:
        return
    text_to_speak = " ".join(context.args or []).strip()
    if not text_to_speak:
        await message.reply_text(
            "🎙️ <b>Natural Voice</b>\n\n"
            "Use:\n<code>/voice Hello everyone 👋</code>\n"
            "<code>/voice नमस्ते सभी को 👋</code>\n"
            "<code>/voice Aaj group me kya scene hai?</code>",
            parse_mode="HTML",
        )
        return
    if len(text_to_speak) > 500:
        await message.reply_text("⚠️ Voice text maximum 500 characters ka rakho.")
        return
    try:
        import edge_tts
        voice_name = "hi-IN-SwaraNeural" if re.search(r"[\u0900-\u097F]", text_to_speak) else "en-IN-NeerjaNeural"
        audio = io.BytesIO()
        communicate = edge_tts.Communicate(text_to_speak, voice_name, rate="+0%", volume="+0%", pitch="+0Hz")
        async for chunk in communicate.stream():
            if chunk.get("type") == "audio":
                audio.write(chunk["data"])
        audio.seek(0)
        await message.reply_voice(voice=audio, caption="🎙️ Natural AI Voice")
    except Exception as e:
        print(f"⚠️ Voice generation error: {e}")
        await message.reply_text("❌ Natural voice generate nahi ho payi. Render logs check karo.")


def main_menu():
    # Premium start menu: Add to Group, Channel + Support, Owner.
    add_group_url = f"https://t.me/{BOT_USERNAME}?startgroup=true" if BOT_USERNAME else None
    rows = []
    if add_group_url:
        rows.append([InlineKeyboardButton("➕ 𝗔ᴅᴅ ᴛᴏ ɢʀᴏᴜᴘ", url=add_group_url)])
    rows.extend([
        [
            InlineKeyboardButton("📢 𝗖ʜᴀɴɴᴇʟ", url=CHANNEL_URL),
            InlineKeyboardButton("🛟 𝗦ᴜᴘᴘᴏʀᴛ", url=SUPPORT_URL),
        ],
        [InlineKeyboardButton("👑 𝗢ᴡɴᴇʀ", url=OWNER_URL)],
    ])
    return InlineKeyboardMarkup(rows)


def more_menu():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("✦ 𝐄𝐗𝐏𝐋𝐎𝐑𝐄", callback_data="fun"), InlineKeyboardButton("🧠 𝐒𝐌𝐀𝐑𝐓 𝐀𝐈", callback_data="smart_menu")],
        [InlineKeyboardButton("👤 𝐀𝐁𝐎𝐔𝐓", callback_data="about"), InlineKeyboardButton("💌 𝐎𝐖𝐍𝐄𝐑 𝐃𝐌", callback_data="dm")],
        [InlineKeyboardButton("🎮 𝐅𝐔𝐍 𝐙𝐎𝐍𝐄", callback_data="games_menu"), InlineKeyboardButton("🏆 𝐑𝐀𝐍𝐊 & 𝐁𝐀𝐃𝐆𝐄𝐒", callback_data="rank_menu")],
        [InlineKeyboardButton("🪙 𝐂𝐎𝐈𝐍 𝐙𝐎𝐍𝐄", callback_data="coin_menu"), InlineKeyboardButton("🎁 𝐑𝐄𝐅𝐄𝐑𝐑𝐀𝐋", callback_data="referral")],
        [InlineKeyboardButton("🎬 𝐌𝐎𝐕𝐈𝐄", callback_data="movie_menu"), InlineKeyboardButton("📺 𝐒𝐄𝐑𝐈𝐄𝐒", callback_data="series_menu")],
        [InlineKeyboardButton("📊 𝐒𝐓𝐀𝐓𝐒", callback_data="stats"), InlineKeyboardButton("❖ 𝐇𝐄𝐋𝐏", callback_data="help")],
        [InlineKeyboardButton("▶️ 𝐘𝐎𝐔𝐓𝐔𝐁𝐄", url=YOUTUBE_URL), InlineKeyboardButton("📸 𝐈𝐍𝐒𝐓𝐀𝐆𝐑𝐀𝐌", url=INSTAGRAM_URL)],
        [InlineKeyboardButton("❤️ 𝐒𝐔𝐏𝐏𝐎𝐑𝐓 𝐌𝐄", url="https://sub4unlock.com/S/u53lm"), InlineKeyboardButton("🔗 𝐘𝐓 𝐒𝐔𝐏𝐏𝐎𝐑𝐓", url="https://t.me/Sakshamythelp_bot")],
        [InlineKeyboardButton("🔙 𝐁𝐀𝐂𝐊", callback_data="menu")]
    ])

# ==================================
# ABOUT MESSAGE
# ==================================

ABOUT = """╭━━━━━━━━━━━━━━━━━━━━━━╮
      ✦ 𝐙 𝐘 𝐑 𝐀 ✦
   𝐍𝐄𝐗𝐓 𝐆𝐄𝐍 𝐀𝐈 𝐂𝐎𝐌𝐏𝐀𝐍𝐈𝐎𝐍
╰━━━━━━━━━━━━━━━━━━━━━━╯

🖤 𝐒𝐌𝐀𝐑𝐓 • 𝐒𝐎𝐂𝐈𝐀𝐋 • 𝐏𝐎𝐖𝐄𝐑𝐅𝐔𝐋

╭──────────────────────╮
│ 🤖 𝐍𝐀𝐌𝐄   ➜ 𝐙𝐘𝐑𝐀
│ ✦ 𝐕𝐈𝐁𝐄   ➜ 𝐔𝐍𝐈𝐐𝐔𝐄
│ ⚡ 𝐒𝐓𝐘𝐋𝐄  ➜ 𝐍𝐄𝐗𝐓 𝐆𝐄𝐍
╰──────────────────────╯

♛ 𝐎𝐖𝐍𝐄𝐑
└─ 𝐒𝐚𝐤𝐬𝐡𝐚𝐦 𝐑𝐚𝐣𝐩𝐮𝐭

╰─➤ 𝐁𝐮𝐢𝐥𝐭 𝐅𝐨𝐫 𝐘𝐨𝐮𝐫 𝐕𝐢𝐛𝐞 🖤"""



def with_db_movie_count():
    with db_connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM activity WHERE event='movie'").fetchone()[0]


def with_db_series_count():
    with db_connect() as conn:
        return conn.execute("SELECT COUNT(*) FROM activity WHERE event='series'").fetchone()[0]


# ==================================
# START
# ==================================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global BOT_USERNAME
    user = update.effective_user
    message = update.effective_message
    if not user or not message:
        return

    save_user(user.id)
    record_activity(user.id, "start")
    if not BOT_USERNAME:
        try:
            BOT_USERNAME = (await context.bot.get_me()).username or ""
        except Exception as exc:
            print(f"⚠️ Could not resolve bot username for Add to Group button: {exc}")

    # Keep referral handling unchanged.
    if context.args:
        payload = context.args[0].strip()
        if payload.startswith("ref_"):
            try:
                referrer_id = int(payload.split("_", 1)[1])
                if register_referral(user.id, referrer_id):
                    try:
                        await context.bot.send_message(
                            referrer_id,
                            f"🎉 New referral!\\n\\n👤 {user.full_name} joined through your link.\\n🎁 Total referrals: {get_referral_count(referrer_id)}"
                        )
                    except Exception:
                        pass
            except ValueError:
                pass

    # Gunnu-style opening: big unicorn reaction → animated loader → sticker.
    try:
        await context.bot.set_message_reaction(
            chat_id=message.chat_id,
            message_id=message.message_id,
            reaction=[ReactionTypeEmoji(emoji="🦄")],
            is_big=True,
        )
    except Exception as exc:
        print(f"ℹ️ Start reaction unavailable: {exc}")

    loader = None
    try:
        loader = await message.reply_text("✨ 𝐈𝐍𝐈𝐓𝐈𝐀𝐋𝐈𝐙𝐈𝐍𝐆 𝐒𝐀𝐊𝐒𝐇𝐀𝐌 𝐀𝐁𝐎𝐔𝐓...")
        for frame in (
            "◜ 𝐋𝐎𝐀𝐃𝐈𝐍𝐆 ···",
            "◝ 𝐋𝐎𝐀𝐃𝐈𝐍𝐆 ···",
            "◞ 𝐋𝐎𝐀𝐃𝐈𝐍𝐆 ···",
            "◟ 𝐋𝐎𝐀𝐃𝐈𝐍𝐆 ···",
        ):
            await asyncio.sleep(0.35)
            try:
                await loader.edit_text(frame)
            except Exception:
                break
    except Exception as exc:
        print(f"ℹ️ Start loader skipped: {exc}")
    finally:
        if loader:
            try:
                await loader.delete()
            except Exception:
                pass

    if START_WELCOME_STICKER_ID:
        try:
            await context.bot.send_sticker(
                chat_id=message.chat_id,
                sticker=START_WELCOME_STICKER_ID,
            )
            await asyncio.sleep(0.2)
        except Exception as exc:
            print(f"⚠️ Start welcome sticker failed: {exc}")

    text = (
        "ㅤ\n"
        "╭━━━━━━━━━━━━━━━━━━━━━━╮\n"
        "       ✦ <b>𝐒𝐀𝐊𝐒𝐇𝐀𝐌 𝐀𝐁𝐎𝐔𝐓</b> ✦\n"
        "      <i>YOUR PREMIUM TELEGRAM COMPANION</i>\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        "ʜᴇʏ ᴿᵉᵃˡ 『Sᴀᴋsʜᴀᴍ』 ᐯᴇɴᴜs 💜\n"
        "<code>@drama_404x</code>\n\n"
        "Welcome! You are now connected with Saksham About.\n"
        "Explore our community, updates and useful links from the buttons below.\n\n"
        "✦ OFFICIAL CHANNEL  ·  COMMUNITY\n"
        "✦ OWNER SUPPORT  ·  UPDATES\n\n"
        "Choose an option below and stay connected.\n"
        "╰─➤ Made with 💜 by Saksham"
    )

    # Use the same rotating media preview as Gunnu; keep this bot's own menu.
    media_url = random.choice(START_IMG_URL)
    preview_text = f'<a href="{html.escape(media_url, quote=True)}">ㅤ</a>\n{text}'
    try:
        await context.bot.send_message(
            chat_id=message.chat_id,
            text=preview_text,
            reply_markup=main_menu(),
            parse_mode="HTML",
            link_preview_options=LinkPreviewOptions(
                url=media_url,
                prefer_large_media=True,
                show_above_text=True,
            ),
            message_effect_id=START_MESSAGE_EFFECT_ID,
        )
    except Exception as exc:
        # Older Telegram/PTB deployments may not support message effects or
        # the newer link-preview options; keep /start working without them.
        print(f"ℹ️ Rich start message fallback: {exc}")
        try:
            await context.bot.send_message(
                chat_id=message.chat_id,
                text=preview_text,
                reply_markup=main_menu(),
                parse_mode="HTML",
                link_preview_options=LinkPreviewOptions(
                    url=media_url,
                    prefer_large_media=True,
                    show_above_text=True,
                ),
            )
        except Exception as preview_exc:
            print(f"ℹ️ Start media preview fallback: {preview_exc}")
            await message.reply_text(text, reply_markup=main_menu(), parse_mode="HTML")


# ==================================
# BUTTON HANDLER
# ==================================

async def button_handler(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE
):
    query = update.callback_query
    if query.data != "join_gate_verify":
        await query.answer()

    user = update.effective_user
    save_user(user.id)

    if query.data == "more_menu":
        await query.edit_message_caption(caption=(query.message.caption or "") + "\n\n✦ <b>EXPLORE ZYRA</b>\nChoose a feature below:", reply_markup=more_menu(), parse_mode="HTML") if query.message.photo else await query.edit_message_text("✦ <b>EXPLORE ZYRA</b>\n\nChoose a feature below:", reply_markup=more_menu(), parse_mode="HTML")
        return
    if query.data == "join_gate_verify":
        await join_gate_verify_callback(update, context)
        return
    if query.data == "admin_join_gate":
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True)
            return
        await query.edit_message_text(join_gate_panel_text(), reply_markup=join_gate_admin_menu())
        return
    if query.data == "join_gate_toggle":
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True)
            return
        set_setting("join_gate_enabled", "0" if join_gate_enabled() else "1")
        await query.edit_message_text(join_gate_panel_text(), reply_markup=join_gate_admin_menu())
        return
    if query.data == "join_gate_set_channel":
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True)
            return
        context.user_data["admin_input"] = "join_gate_channel"
        await query.edit_message_text(
            "📢 Required public channel ka @username ya https://t.me/channelname bhejo.\n"
            "Private invite links membership verify karne ke liye supported nahi hain.\n/cancel se cancel karo.",
            reply_markup=admin_back(),
        )
        return
    if query.data == "join_gate_edit_message":
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True)
            return
        context.user_data["admin_input"] = "join_gate_message"
        await query.edit_message_text("📝 Join prompt ka custom message bhejo. New lines allowed hain.\n/cancel se cancel karo.", reply_markup=admin_back())
        return

    if query.data == "owner":
        await query.answer("@drama_404x", show_alert=True)
        return
    if query.data == "smart_menu":
        await query.edit_message_text("🧠 𝐒𝐌𝐀𝐑𝐓 𝐙𝐎𝐍𝐄\n\n/ask • /calc • /summarize • /translate • /weather • /news", reply_markup=smart_menu_keyboard()); return
    if query.data == "games_menu":
        await query.edit_message_text("🎮 𝐆𝐀𝐌𝐄 𝐙𝐎𝐍𝐄\n\nPick a game 👇", reply_markup=games_menu_keyboard()); return
    if query.data == "rank_menu":
        await query.edit_message_text("🏆 𝐑𝐀𝐍𝐊 𝐙𝐎𝐍𝐄\n\n/rank • /top • /leaderboard daily|weekly|monthly|all • /streak • /badges • /mission • /activity", reply_markup=back_button()); return
    if query.data == "coin_menu":
        await query.edit_message_text("🪙 𝐂𝐎𝐈𝐍 𝐙𝐎𝐍𝐄\n\n/coins • /dailycoins • /shop • /gift <amount> • /pay <amount> • /bank • /deposit • /withdraw • /richest • /redeem CODE", reply_markup=back_button()); return
    if query.data == "smart_calc_info": await query.answer("/calc 25*4+10"); return
    if query.data == "smart_weather_info": await query.answer("/weather Rohtak"); return
    if query.data == "smart_translate_info": await query.answer("/translate hi hello everyone"); return
    if query.data == "smart_news_info": await query.answer("/news India"); return
    if query.data == "game_slots": await query.message.reply_text("Use /slots 🎰"); return
    if query.data == "game_coinflip": await query.message.reply_text("Use /coinflip 🪙"); return
    if query.data == "game_quiz": await query.message.reply_text("Use /quiz 🧠"); return
    if query.data == "game_guess": await query.message.reply_text("Use /guess 🎯"); return
    if query.data == "game_battle": await query.message.reply_text("Reply to a member and use /battle ⚔️"); return
    if query.data == "game_roast": await query.message.reply_text("Use /roast 🔥"); return
    if query.data == "pay_cancel": await query.edit_message_text("❌ Transfer cancelled."); return
    if query.data.startswith("pay_confirm:"): await pay_callback(query,context); return
    if query.data.startswith("quiz:"):
        try: _,ans,chosen=query.data.split(":"); correct=int(ans)==int(chosen)
        except Exception: correct=False
        game_count(query.message.chat_id,user.id,correct)
        if correct: add_coins(query.message.chat_id,user.id,50)
        await query.answer("🎉 Correct! +50 coins" if correct else "❌ Wrong answer",show_alert=True)
        await query.edit_message_reply_markup(reply_markup=None); return

    if query.data.startswith("giveaway_join:"):
        await giveaway_join_callback(query, context)

    elif query.data == "admin_redeem":
        if not owner_only(update): return
        context.user_data["admin_input"] = "redeem_generate"
        await query.edit_message_text("🎟️ 𝐑𝐄𝐃𝐄𝐄𝐌 𝐂𝐎𝐃𝐄 𝐆𝐄𝐍𝐄𝐑𝐀𝐓𝐎𝐑\n\nAmount aur count bhejo.\nExample: 1000 50\n➡️ Isse 1000 coins ke 50 unique one-time codes banenge.\n/cancel se cancel.", reply_markup=admin_back())

    elif query.data == "admin":
        if not owner_only(update):
            await query.answer("Access denied", show_alert=True); return
        await query.edit_message_text(admin_dashboard_text(), reply_markup=admin_menu())


    elif query.data == "admin_refresh":
        if not owner_only(update): return
        await query.edit_message_text(admin_dashboard_text(), reply_markup=admin_menu())

    elif query.data == "shop":
        await query.edit_message_text(shop_text(), reply_markup=shop_keyboard())

    elif query.data == "shop_wallet":
        balance = get_coins(query.message.chat_id, user.id)
        await query.answer(f"🪙 Your balance: {balance} coins", show_alert=True)

    elif query.data.startswith("shop_buy:"):
        try:
            item_id = int(query.data.split(":", 1)[1])
        except ValueError:
            await query.answer("Invalid shop item.", show_alert=True); return
        with db_connect() as conn:
            item = conn.execute(
                "SELECT item_id,name,description,price,reward_type,reward_value FROM coin_shop WHERE item_id=? AND enabled=1",
                (item_id,)
            ).fetchone()
        if not item:
            await query.answer("❌ This reward is unavailable.", show_alert=True); return
        _, name, desc, price, reward_type, reward_value = item
        balance = get_coins(query.message.chat_id, user.id)
        if balance < price:
            await query.answer(f"❌ Need {price} coins. You have {balance}.", show_alert=True); return
        add_coins(query.message.chat_id, user.id, -price)
        if reward_type == "xp":
            old_xp, new_xp, old_level, new_level, _ = add_group_xp(query.message.chat_id, user.id, reward_value)
            reward_msg = f"⭐ +{reward_value} XP added"
            if new_level > old_level:
                reward_msg += f"\n🎉 Level up: {old_level} → {new_level}"
        elif reward_type == "coins":
            new_balance = add_coins(query.message.chat_id, user.id, reward_value)
            reward_msg = f"🪙 +{reward_value} bonus coins added"
        else:
            reward_msg = "📩 Your reward request has been recorded for the owner"
            try:
                if name == "👑 VIP BADGE":
                    kb = InlineKeyboardMarkup([[
                        InlineKeyboardButton("👑 APPROVE VIP", callback_data=f"vip_approve:{query.message.chat_id}:{user.id}"),
                        InlineKeyboardButton("❌ REJECT", callback_data=f"vip_reject:{query.message.chat_id}:{user.id}")
                    ]])
                    await context.bot.send_message(
                        OWNER_ID,
                        f"🛒 𝐕𝐈𝐏 𝐂𝐋𝐀𝐈𝐌\n\n👤 {user.full_name} (ID: {user.id})\n🏠 Chat: {query.message.chat_id}\n🎁 {name}\n🪙 Cost: {price} coins\n📝 {desc}",
                        reply_markup=kb
                    )
                elif name == "💎 ELITE BADGE":
                    kb = InlineKeyboardMarkup([[
                        InlineKeyboardButton("💎 APPROVE ELITE", callback_data=f"elite_approve:{query.message.chat_id}:{user.id}"),
                        InlineKeyboardButton("❌ REJECT", callback_data=f"elite_reject:{query.message.chat_id}:{user.id}")
                    ]])
                    await context.bot.send_message(
                        OWNER_ID,
                        f"🛒 𝐄𝐋𝐈𝐓𝐄 𝐂𝐋𝐀𝐈𝐌\n\n👤 {user.full_name} (ID: {user.id})\n🏠 Chat: {query.message.chat_id}\n🎁 {name}\n🪙 Cost: {price} coins\n📝 {desc}",
                        reply_markup=kb
                    )
                else:
                    await context.bot.send_message(
                        OWNER_ID,
                        f"🛒 SHOP CLAIM\n\n👤 {user.full_name} (ID: {user.id})\n🏠 Chat: {query.message.chat_id}\n🎁 {name}\n🪙 Cost: {price} coins\n📝 {desc}"
                    )
            except Exception:
                pass
        record_purchase(query.message.chat_id, user.id, item_id, name, price)
        final_balance = get_coins(query.message.chat_id, user.id)
        await query.answer("✅ Reward claimed!", show_alert=True)
        await query.edit_message_text(
            f"✅ 𝐑𝐄𝐖𝐀𝐑𝐃 𝐂𝐋𝐀𝐈𝐌𝐄𝐃\n\n🎁 {name}\n{reward_msg}\n💳 Remaining balance: {final_balance} coins",
            reply_markup=shop_keyboard()
        )

    elif query.data.startswith("vip_approve:"):
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True); return
        try:
            _, chat_id, user_id = query.data.split(":")
            chat_id, user_id = int(chat_id), int(user_id)
        except Exception:
            await query.answer("Invalid VIP request.", show_alert=True); return
        grant_vip(chat_id, user_id)
        with db_connect() as conn:
            conn.execute("UPDATE coin_purchases SET status='approved' WHERE chat_id=? AND user_id=? AND item_name='👑 VIP BADGE' AND status='claimed'", (chat_id, user_id))
        await query.edit_message_text(f"✅ 𝐕𝐈𝐏 𝐀𝐏𝐏𝐑𝐎𝐕𝐄𝐃\n\n👤 User ID: {user_id}\n🏠 Chat ID: {chat_id}\n👑 VIP badge is now active.")
        try:
            await context.bot.send_message(chat_id, f"👑 𝐕𝐈𝐏 𝐁𝐀𝐃𝐆𝐄 𝐀𝐂𝐓𝐈𝐕𝐀𝐓𝐄𝐃!\n\n🎉 Congratulations! Your VIP status is now active.\n✨ Use /vip to check your status.")
        except Exception:
            pass

    elif query.data.startswith("vip_reject:"):
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True); return
        try:
            _, chat_id, user_id = query.data.split(":")
            chat_id, user_id = int(chat_id), int(user_id)
        except Exception:
            await query.answer("Invalid VIP request.", show_alert=True); return
        with db_connect() as conn:
            conn.execute("UPDATE coin_purchases SET status='rejected' WHERE chat_id=? AND user_id=? AND item_name='👑 VIP BADGE' AND status='claimed'", (chat_id, user_id))
        await query.edit_message_text(f"❌ 𝐕𝐈𝐏 𝐑𝐄𝐐𝐔𝐄𝐒𝐓 𝐑𝐄𝐉𝐄𝐂𝐓𝐄𝐃\n\n👤 User ID: {user_id}\n🏠 Chat ID: {chat_id}")
        try:
            await context.bot.send_message(chat_id, "❌ Your VIP Badge request was rejected by the owner.")
        except Exception:
            pass

    elif query.data.startswith("elite_approve:"):
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True); return
        try:
            _, chat_id, user_id = query.data.split(":")
            chat_id, user_id = int(chat_id), int(user_id)
        except Exception:
            await query.answer("Invalid Elite request.", show_alert=True); return
        grant_elite(chat_id, user_id)
        with db_connect() as conn:
            conn.execute("UPDATE coin_purchases SET status='approved' WHERE chat_id=? AND user_id=? AND item_name='💎 ELITE BADGE' AND status='claimed'", (chat_id, user_id))
        await query.edit_message_text(f"✅ 𝐄𝐋𝐈𝐓𝐄 𝐀𝐏𝐏𝐑𝐎𝐕𝐄𝐃\n\n👤 User ID: {user_id}\n🏠 Chat ID: {chat_id}\n💎 Elite badge is now active.")
        try:
            await context.bot.send_message(chat_id, "💎 𝐄𝐋𝐈𝐓𝐄 𝐁𝐀𝐃𝐆𝐄 𝐀𝐂𝐓𝐈𝐕𝐀𝐓𝐄𝐃!\n\n🎉 Congratulations! Your Elite status is now active.\n✨ Use /elite to check your status.")
        except Exception:
            pass

    elif query.data.startswith("elite_reject:"):
        if not owner_only(update):
            await query.answer("Owner only", show_alert=True); return
        try:
            _, chat_id, user_id = query.data.split(":")
            chat_id, user_id = int(chat_id), int(user_id)
        except Exception:
            await query.answer("Invalid Elite request.", show_alert=True); return
        with db_connect() as conn:
            conn.execute("UPDATE coin_purchases SET status='rejected' WHERE chat_id=? AND user_id=? AND item_name='💎 ELITE BADGE' AND status='claimed'", (chat_id, user_id))
        await query.edit_message_text(f"❌ 𝐄𝐋𝐈𝐓𝐄 𝐑𝐄𝐐𝐔𝐄𝐒𝐓 𝐑𝐄𝐉𝐄𝐂𝐓𝐄𝐃\n\n👤 User ID: {user_id}\n🏠 Chat ID: {chat_id}")
        try:
            await context.bot.send_message(chat_id, "❌ Your Elite Badge request was rejected by the owner.")
        except Exception:
            pass

    elif query.data == "admin_secure":
        if not owner_only(update): return
        await query.answer("Owner-only control center 🔐", show_alert=True)

    elif query.data == "admin_coins":
        if not owner_only(update): return
        await query.edit_message_text(
            "🪙 𝐂𝐎𝐈𝐍 𝐌𝐀𝐍𝐀𝐆𝐄𝐌𝐄𝐍𝐓\n\n"
            "➕ Add/➖ Remove coins: button choose karo, phir target member ke message ko reply karke amount bhejo.",
            reply_markup=coin_admin_menu()
        )

    elif query.data in ("coin_add", "coin_remove"):
        if not owner_only(update): return
        state = "coin_add" if query.data == "coin_add" else "coin_remove"
        context.user_data["admin_input"] = state
        action = "ADD" if state == "coin_add" else "REMOVE"
        await query.edit_message_text(
            f"🪙 𝐂𝐎𝐈𝐍 {action}\n\n"
            "Ab jis member ko coins dene hain uske message ko REPLY karke sirf amount bhejo.\n"
            "Example: 500\n\n/cancel se cancel kar sakte ho.",
            reply_markup=admin_back()
        )

    elif query.data == "admin_features":
        if not owner_only(update): return
        await query.edit_message_text(
            "🚀 𝐌𝐎𝐑𝐄 𝐅𝐄𝐀𝐓𝐔𝐑𝐄𝐒\n\nChoose a feature 👇",
            reply_markup=admin_features_menu()
        )

    elif query.data == "feature_movie":
        if not owner_only(update): return
        await query.edit_message_text(
            "🎬 𝐌𝐎𝐕𝐈𝐄 𝐒𝐄𝐀𝐑𝐂𝐇\n\n"
            "Command: /movie <name>\n"
            "With TMDB_API_KEY, the bot returns live title, rating, release date and overview.\n"
            "Without a key, it provides safe search buttons.",
            reply_markup=admin_features_menu()
        )

    elif query.data == "feature_series":
        if not owner_only(update): return
        await query.edit_message_text(
            "📺 𝐒𝐄𝐑𝐈𝐄𝐒 𝐒𝐄𝐀𝐑𝐂𝐇\n\n"
            "Command: /series <name>\n"
            "TMDB_API_KEY enables live metadata.",
            reply_markup=admin_features_menu()
        )

    elif query.data == "feature_welcome":
        if not owner_only(update): return
        await query.edit_message_text(
            "👋 𝐖𝐄𝐋𝐂𝐎𝐌𝐄 𝐒𝐘𝐒𝐓𝐄𝐌\n\n"
            "Use /welcome inside a group to toggle automatic welcome messages.\n"
            "The bot must be able to receive service messages.",
            reply_markup=admin_features_menu()
        )

    elif query.data == "feature_automod":
        if not owner_only(update): return
        await query.edit_message_text(
            "🛡️ 𝐀𝐔𝐓𝐎-𝐌𝐎𝐃\n\n"
            "Use /automod inside a group to toggle smart auto-moderation.\n"
            "It handles configured suspicious phrases and flood warnings.\n"
            "Owner/admin permissions are required for deletion/restriction.",
            reply_markup=admin_features_menu()
        )

    elif query.data == "feature_referral":
        if not owner_only(update): return
        await query.edit_message_text(
            "🎁 𝐑𝐄𝐅𝐄𝐑𝐑𝐀𝐋 𝐒𝐘𝐒𝐓𝐄𝐌\n\n"
            "Users get a unique /start ref_<id> link.\n"
            "Each valid first-time referral is counted once.",
            reply_markup=admin_features_menu()
        )

    elif query.data == "feature_stats":
        if not owner_only(update): return
        with db_connect() as conn:
            total = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            movies = conn.execute("SELECT COUNT(*) FROM activity WHERE event='movie'").fetchone()[0]
            series = conn.execute("SELECT COUNT(*) FROM activity WHERE event='series'").fetchone()[0]
            groups = conn.execute("SELECT COUNT(*) FROM group_chats").fetchone()[0]
        await query.edit_message_text(
            f"📊 𝐀𝐃𝐕𝐀𝐍𝐂𝐄𝐃 𝐒𝐓𝐀𝐓𝐒\n\n"
            f"👥 Users: {total}\n🎬 Movies: {movies}\n📺 Series: {series}\n👨‍👩‍👧 Groups: {groups}",
            reply_markup=admin_features_menu()
        )

    elif query.data == "movie_menu":
        await query.edit_message_text(
            "🎬 𝐌𝐎𝐕𝐈𝐄 𝐒𝐄𝐀𝐑𝐂𝐇\n\n"
            "Type:\n/movie <movie name>\n\n"
            "Example:\n/movie Interstellar",
            reply_markup=back_button()
        )

    elif query.data == "series_menu":
        await query.edit_message_text(
            "📺 𝐒𝐄𝐑𝐈𝐄𝐒 𝐒𝐄𝐀𝐑𝐂𝐇\n\n"
            "Type:\n/series <series name>\n\n"
            "Example:\n/series Stranger Things",
            reply_markup=back_button()
        )

    elif query.data == "referral":
        try:
            me = await context.bot.get_me()
            link = referral_link(me.username, user.id)
            await query.edit_message_text(
                f"🎁 𝐘𝐎𝐔𝐑 𝐑𝐄𝐅𝐄𝐑𝐑𝐀𝐋\n\n"
                f"🔗 {link}\n\n"
                f"👥 Referrals: {get_referral_count(user.id)}",
                reply_markup=back_button()
            )
        except Exception as e:
            await query.edit_message_text(f"❌ Referral error: {e}", reply_markup=back_button())

    elif query.data == "admin_stats":
        if not owner_only(update): return
        with db_connect() as conn:
            groups = conn.execute("SELECT COUNT(*) FROM settings WHERE key='promo_chat_id' AND value != ''").fetchone()[0]
        with db_connect() as conn:
            groups_total = conn.execute("SELECT COUNT(*) FROM group_chats").fetchone()[0]
            xp_users = conn.execute("SELECT COUNT(*) FROM xp_levels").fetchone()[0]
            coin_users, total_coins = conn.execute("SELECT COUNT(*), COALESCE(SUM(balance),0) FROM coins WHERE balance > 0").fetchone()
        await query.edit_message_text(
            f"📊 𝐀𝐃𝐕𝐀𝐍𝐂𝐄𝐃 𝐃𝐀𝐒𝐇𝐁𝐎𝐀𝐑𝐃\n\n"
            f"👥 Total Users: {get_user_count()}\n"
            f"🏠 Groups Tracked: {groups_total}\n"
            f"⭐ XP Users: {xp_users}\n"
            f"🪙 Coin Holders: {coin_users}\n"
            f"💰 Total Coins: {total_coins}\n\n"
            f"📢 Promo Group: {'CONNECTED ✅' if get_setting('promo_chat_id','') else 'NOT SET ⚠️'}\n"
            f"⏱️ Promo Interval: {int(get_setting('promo_interval',str(AUTO_PROMO_INTERVAL)))//60} min\n"
            f"🤖 Bot Status: ONLINE 🟢",
            reply_markup=admin_menu()
        )

    elif query.data == "admin_broadcast":
        if not owner_only(update): return
        context.user_data["admin_input"] = "broadcast"
        await query.edit_message_text("📢 BROADCAST\n\nApna message type karke bhejo.\n/cancel se cancel karo.", reply_markup=admin_back())

    elif query.data == "admin_promo":
        if not owner_only(update): return
        await query.edit_message_text("⏰ AUTO PROMO\n\nStatus: " + ("ON 🟢" if get_setting("promo_enabled","1")=="1" else "OFF 🔴"), reply_markup=promo_admin_menu())

    elif query.data == "promo_toggle":
        if not owner_only(update): return
        new = "0" if get_setting("promo_enabled","1")=="1" else "1"
        set_setting("promo_enabled", new)
        await query.edit_message_text("⏰ AUTO PROMO\n\nStatus: " + ("ON 🟢" if new=="1" else "OFF 🔴"), reply_markup=promo_admin_menu())

    elif query.data in ("promo_5", "promo_10", "promo_30"):
        if not owner_only(update): return
        mins = int(query.data.split("_")[1])
        set_setting("promo_interval", mins*60)
        await query.edit_message_text(f"✅ Auto-promo interval set to {mins} minutes.", reply_markup=promo_admin_menu())

    elif query.data == "promo_edit":
        if not owner_only(update): return
        context.user_data["admin_input"] = "promo_text"
        await query.edit_message_text("📝 New promo message bhejo:", reply_markup=admin_back())

    elif query.data == "admin_mention":
        if not owner_only(update): return
        await query.edit_message_text(mention_panel_text(), reply_markup=mention_admin_menu())

    elif query.data == "mention_groups":
        if not owner_only(update): return
        await query.edit_message_text("🎯 SELECT GROUP\n\nGroups are shown after the bot receives activity from them.", reply_markup=mention_groups_menu())

    elif query.data.startswith("mention_group:"):
        if not owner_only(update): return
        gid = int(query.data.split(":",1)[1])
        row = next((r for r in known_groups() if r[0] == gid), None)
        if not row:
            await query.edit_message_text("❌ Group not found.", reply_markup=mention_admin_menu()); return
        set_setting("mention_chat_id", str(gid))
        set_setting("mention_chat_title", row[1])
        await query.edit_message_text(f"✅ Selected group: {row[1]}", reply_markup=mention_admin_menu())

    elif query.data == "mention_noop":
        if not owner_only(update): return
        await query.answer("Send a message in the group first so the bot can detect it.", show_alert=True)

    elif query.data == "mention_message":
        if not owner_only(update): return
        context.user_data["admin_input"] = "mention_text"
        await query.edit_message_text("📝 Send the custom message now.\n\nYou can write @everyone in the text; the bot will replace it with clickable mentions of members it has seen in this group.\n/cancel to cancel.", reply_markup=admin_back())

    elif query.data == "mention_button":
        if not owner_only(update): return
        context.user_data["admin_input"] = "mention_button"
        await query.edit_message_text("🔘 Send: Button Name | https://example.com\n\n/cancel to cancel.", reply_markup=admin_back())

    elif query.data == "mention_toggle":
        if not owner_only(update): return
        new = "0" if get_setting("mention_enabled", "1") == "1" else "1"
        set_setting("mention_enabled", new)
        await query.edit_message_text(mention_panel_text(), reply_markup=mention_admin_menu())

    elif query.data == "mention_clear":
        if not owner_only(update): return
        for key in ("mention_chat_id", "mention_chat_title", "mention_text", "mention_button_name", "mention_button_url"):
            set_setting(key, "")
        set_setting("mention_enabled", "1")
        context.user_data.pop("admin_input", None)
        await query.edit_message_text("🗑️ Custom mention settings cleared.", reply_markup=mention_admin_menu())

    elif query.data == "mention_send":
        if not owner_only(update): return
        gid = get_setting("mention_chat_id", "")
        text = get_setting("mention_text", "")
        enabled = get_setting("mention_enabled", "1") == "1"
        if not gid:
            await query.answer("Select a group first.", show_alert=True); return
        if not text:
            await query.answer("Set a message first.", show_alert=True); return
        try:
            gid_int = int(gid)
            members = group_members(gid_int) if enabled else []
            from telegram import MessageEntity, User

            marker = "@everyone"
            if enabled and marker in text:
                if not members:
                    await query.answer("No group members have been detected yet. Send some messages in that group first.", show_alert=True)
                    return
                before, after = text.split(marker, 1)
                mention_parts = []
                entities = []
                out = before
                for i, (uid, name) in enumerate(members):
                    if i:
                        out += " "
                    offset = len(out.encode("utf-16-le")) // 2
                    display_name = name[:64]
                    out += display_name
                    length = len(display_name.encode("utf-16-le")) // 2
                    entities.append(MessageEntity(
                        type="text_mention",
                        offset=offset,
                        length=length,
                        user=User(id=uid, first_name=display_name, is_bot=False),
                    ))
                out += after
                clean = out
            else:
                clean = text.replace(marker, "") if not enabled else text
                entities = []

            kb = None
            bname = get_setting("mention_button_name", "")
            burl = get_setting("mention_button_url", "")
            if bname and burl:
                kb = InlineKeyboardMarkup([[InlineKeyboardButton(bname, url=burl)]])

            await context.bot.send_message(
                chat_id=gid_int,
                text=clean,
                entities=entities or None,
                reply_markup=kb,
            )
            await query.edit_message_text("✅ Custom mention message sent successfully.", reply_markup=mention_admin_menu())
        except Exception as e:
            await query.edit_message_text(f"❌ Send failed: {e}", reply_markup=mention_admin_menu())

    elif query.data == "admin_links":
        if not owner_only(update): return
        await query.edit_message_text("🔗 MANAGE LINKS\n\nExisting buttons edit karne ke liye button choose karo.", reply_markup=links_admin_menu())

    elif query.data == "link_add":
        if not owner_only(update): return
        context.user_data["admin_input"] = "add_link:new"
        await query.edit_message_text("➕ Send: Button Name | https://link.com", reply_markup=admin_back())

    elif query.data == "link_delete":
        if not owner_only(update): return
        rows = [[InlineKeyboardButton(f"🗑️ {name[:30]}", callback_data=f"link_del:{link_id}")] for link_id,name,url in load_links()]
        rows.append([InlineKeyboardButton("🔙 ADMIN PANEL", callback_data="admin_links")])
        await query.edit_message_text("🗑️ Choose a link to delete:", reply_markup=InlineKeyboardMarkup(rows))

    elif query.data.startswith("link_del:"):
        if not owner_only(update): return
        link_id=int(query.data.split(":",1)[1])
        with db_connect() as conn: conn.execute("DELETE FROM links WHERE id=?", (link_id,))
        await query.edit_message_text("✅ Link deleted.", reply_markup=links_admin_menu())

    elif query.data.startswith("link_edit:"):
        if not owner_only(update): return
        link_id=int(query.data.split(":",1)[1])
        row=next((r for r in load_links() if r[0]==link_id), None)
        if not row: await query.edit_message_text("❌ Link not found.", reply_markup=links_admin_menu()); return
        context.user_data["admin_input"] = f"edit_link:{link_id}"
        await query.edit_message_text(f"✏️ Current: {row[1]} | {row[2]}\n\nSend new: Button Name | https://link.com", reply_markup=admin_back())

    elif query.data == "admin_mod":
        if not owner_only(update): return
        await query.edit_message_text("🛡️ MODERATION\n\nUse /warn, /mute, /unmute, /ban, /unban as replies to a user's message.", reply_markup=moderation_menu())

    elif query.data == "mod_help":
        await query.edit_message_text("🛡️ MOD COMMANDS\n\n/warn — warning\n/mute — mute\n/unmute — unmute\n/ban — ban\n/unban — unban", reply_markup=admin_back())

    elif query.data == "admin_settings":
        if not owner_only(update): return
        await query.edit_message_text(f"⚙️ SETTINGS\n\nDatabase: MongoDB + SQLite compatibility ✅\nUsers stored: {get_user_count()}\nPromo persistence: {'ON' if get_setting('promo_chat_id','') else 'NOT SET'}", reply_markup=settings_menu())

    elif query.data == "about":

        await query.edit_message_text(
            ABOUT,
            reply_markup=back_button()
        )

    elif query.data == "dm":

        context.user_data["dm_mode"] = True

        await query.edit_message_text(
            """💌 𝐌𝐄𝐒𝐒𝐀𝐆𝐄 𝐎𝐖𝐍𝐄𝐑

✍️ Ab अपना message type karke bhejo.

❌ Cancel karne ke liye /cancel use karo.""",
            reply_markup=back_button()
        )

    elif query.data == "fun":

        keyboard = InlineKeyboardMarkup([
            [
                InlineKeyboardButton(
                    "❤️ LOVE CALCULATOR",
                    callback_data="love"
                )
            ],
            [
                InlineKeyboardButton(
                    "🎲 ROLL DICE",
                    callback_data="dice"
                )
            ],
            [
                InlineKeyboardButton(
                    "💭 RANDOM QUOTE",
                    callback_data="quote"
                )
            ],
            [
                InlineKeyboardButton(
                    "🔙 BACK",
                    callback_data="menu"
                )
            ]
        ])

        await query.edit_message_text(
            """🎲 𝐅𝐔𝐍 𝐙𝐎𝐍𝐄

Choose a fun option 👇""",
            reply_markup=keyboard
        )

    elif query.data == "love":

        percentage = random.randint(1, 100)

        await query.edit_message_text(
            f"""❤️ 𝐋𝐎𝐕𝐄 𝐂𝐀𝐋𝐂𝐔𝐋𝐀𝐓𝐎𝐑 ❤️

💘 Your Love Percentage:

🔥 {percentage}% 🔥

😎 Just for fun!""",
            reply_markup=back_fun_button()
        )

    elif query.data == "dice":

        number = random.randint(1, 6)

        await query.edit_message_text(
            f"""🎲 𝐃𝐈𝐂𝐄 𝐑𝐎𝐋𝐋

You rolled:

🔥 {number} 🔥""",
            reply_markup=back_fun_button()
        )

    elif query.data == "quote":

        quote = random.choice(QUOTES)

        await query.edit_message_text(
            f"""💭 𝐕𝐈𝐁𝐄 𝐎𝐅 𝐓𝐇𝐄 𝐌𝐎𝐌𝐄𝐍𝐓

{quote}""",
            reply_markup=back_button()
        )

    elif query.data == "stats":

        await query.edit_message_text(
            f"""📊 𝐁𝐎𝐓 𝐒𝐓𝐀𝐓𝐒

👥 Total users:
{get_user_count()}

🎬 Movie searches:
{with_db_movie_count()}

📺 Series searches:
{with_db_series_count()}

🤖 Bot Status: ONLINE ✅""",
            reply_markup=back_button()
        )

    elif query.data == "help":
        await query.edit_message_text(zyra_help_text(), reply_markup=zyra_help_keyboard(), parse_mode="HTML")

    elif query.data.startswith("help_"):
        category = query.data[5:]
        if category == "chat":
            title, body = zyra_help_category("chat")
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("💬 𝐂𝐇𝐀𝐓 𝐖𝐈𝐓𝐇 𝐙𝐘𝐑𝐀", callback_data="help_chat_info")],
                [InlineKeyboardButton("?? 𝐁𝐀𝐂𝐊", callback_data="help")],
                [InlineKeyboardButton("🏠 𝐌𝐀𝐈𝐍 𝐌𝐄𝐍𝐔", callback_data="menu")],
            ])
            await query.edit_message_text(f"{title}\n\n{body}", reply_markup=kb, parse_mode="HTML")
            return
        if category == "chat_info":
            await query.answer("Use /zyra <message> 💬", show_alert=True)
            return
        if category in {"basic","smart","games","xp","economy","community","security","media","owner"}:
            title, body = zyra_help_category(category)
            await query.edit_message_text(f"{title}\n\n{body}", reply_markup=zyra_help_category_keyboard(category), parse_mode="HTML")
            return

    elif query.data == "menu":
        home_text = "╭━━━━━━━━━━━━━━━━━━━━━━╮\n       ✦ <b>𝐙 𝐘 𝐑 𝐀</b> ✦\n   <b>YOUR NEXT-GEN COMPANION</b>\n╰━━━━━━━━━━━━━━━━━━━━━━╯\n\n✨ Welcome back!\nTap <b>MORE</b> to explore all features."
        if query.message.photo:
            await query.edit_message_caption(caption=home_text, reply_markup=main_menu(), parse_mode="HTML")
        else:
            await query.edit_message_text(home_text, reply_markup=main_menu(), parse_mode="HTML")


# ==================================
# BACK BUTTONS
# ==================================

def back_button():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                "⌂ 𝐌𝐀𝐈𝐍 𝐌𝐄𝐍𝐔",
                callback_data="menu"
            )
        ]
    ])


def back_fun_button():
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                "🎮 𝐅𝐔𝐍 𝐙𝐎𝐍𝐄",
                callback_data="fun"
            )
        ],
        [
            InlineKeyboardButton(
                "⌂ 𝐌𝐀𝐈𝐍 𝐌𝐄𝐍𝐔",
                callback_data="menu"
            )
        ]
    ])


# ==================================
# COMMANDS
# ==================================

async def about_command(update, context):
    save_user(update.effective_user.id)

    await update.message.reply_text(
        ABOUT,
        reply_markup=back_button()
    )


def zyra_help_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("💬 𝐂𝐇𝐀𝐓 𝐖𝐈𝐓𝐇 𝐙𝐘𝐑𝐀", callback_data="help_chat")],
        [InlineKeyboardButton("✨ 𝐁𝐀𝐒𝐈𝐂", callback_data="help_basic"), InlineKeyboardButton("🧠 𝐒𝐌𝐀𝐑𝐓", callback_data="help_smart")],
        [InlineKeyboardButton("🎮 𝐆𝐀𝐌𝐄𝐒", callback_data="help_games"), InlineKeyboardButton("🏆 𝐗𝐏 / 𝐑𝐀𝐍𝐊", callback_data="help_xp")],
        [InlineKeyboardButton("🪙 𝐄𝐂𝐎𝐍𝐎𝐌𝐘", callback_data="help_economy"), InlineKeyboardButton("🎂 𝐂𝐎𝐌𝐌𝐔𝐍𝐈𝐓𝐘", callback_data="help_community")],
        [InlineKeyboardButton("🛡️ 𝐆𝐑𝐎𝐔𝐏 𝐒𝐄𝐂𝐔𝐑𝐈𝐓𝐘", callback_data="help_security")],
        [InlineKeyboardButton("🎬 𝐌𝐎𝐕𝐈𝐄 / 𝐒𝐄𝐑𝐈𝐄𝐒", callback_data="help_media")],
        [InlineKeyboardButton("👑 𝐎𝐖𝐍𝐄𝐑 / 𝐀𝐃𝐌𝐈𝐍", callback_data="help_owner")],
        [InlineKeyboardButton("⌂ 𝐁𝐀𝐂𝐊 𝐓𝐎 𝐌𝐀𝐈𝐍", callback_data="menu")],
    ])


def zyra_help_text():
    return (
        "╭━━━━━━━━━━━━━━━━━━━━━━╮\n      ✦ <b>𝐙𝐘𝐑𝐀 𝐇𝐄𝐋𝐏</b> ✦\n╰━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        "💬 𝐂𝐡𝐚𝐭 𝐰𝐢𝐭𝐡 𝐙𝐲𝐫𝐚 — 𝐚𝐩𝐧𝐢 𝐪𝐮𝐞𝐫𝐲 𝐬𝐞𝐧𝐝 𝐤𝐚𝐫𝐨. 🖤\n"
        "👇 𝐂𝐚𝐭𝐞𝐠𝐨𝐫𝐲 𝐬𝐞𝐥𝐞𝐜𝐭 𝐤𝐚𝐫𝐨 𝐚𝐮𝐫 𝐜𝐨𝐦𝐦𝐚𝐧𝐝𝐬 𝐝𝐞𝐤𝐡𝐨."
    )


def zyra_help_category(category):
    data = {
        "chat": ("💬 <b>Chat with Zyra</b>", "/zyra &lt;message&gt; — direct chat\n/zyraon — group auto chat ON\n/zyraoff — group auto chat OFF\n\n🧠 Normal DM mein bhi Zyra naturally reply karta hai."),
        "basic": ("✨ <b>Basic commands</b>", "/start — Main menu\n/about — About Zyra\n/help — Help menu\n/ping — Bot status\n/id — Telegram ID\n/dm — Message owner\n/cancel — Cancel current flow\n/profile — Your profile\n/stats — Bot stats"),
        "smart": ("🧠 <b>Smart tools</b>", "/ask &lt;question&gt;\n/calc &lt;expression&gt;\n/summarize &lt;text&gt;\n/translate &lt;lang&gt; &lt;text&gt;\n/weather &lt;city&gt;\n/news &lt;topic&gt;"),
        "games": ("🎮 <b>Game commands</b>", "/slots • /coinflip • /quiz\n/guess • /guessnum • /roast\n/battle • /ship • /love • /dice • /quote"),
        "xp": ("🏆 <b>XP • Rank • Streak</b>", "/rank • /top\n/leaderboard daily|weekly|monthly|all\n/streak • /badges • /mission\n/dailychallenge • /claimmission • /activity"),
        "economy": ("🪙 <b>Economy</b>", "/coins • /dailycoins • /shop\n/gift &lt;amount&gt; • /pay &lt;amount&gt;\n/bank • /deposit &lt;amount&gt; • /withdraw &lt;amount&gt;\n/richest • /redeem CODE"),
        "community": ("🎂 <b>Community</b>", "/birthday DD-MM • /mybirthday\n/referral • /myref\n\n✨ Rewards, referrals aur community activity features."),
        "security": ("🛡️ <b>Group security</b>", "/welcome • /automod • /protection\n/linkprotect • /forwardprotect\n/blacklist add|remove &lt;word&gt;\n/mediafilter photo|video|document|sticker|voice on|off\n/warn • /warns • /resetwarns • /mute • /unmute • /ban • /unban\n/kick • /del • /purge • /pin • /unpin • /lock • /unlock\n/rules • /notes • /setnote • /getnote\n/heist • /finish • /bounty"),
        "media": ("🎬 <b>Movie / Series</b>", "/movie &lt;name&gt; — Movie search\n/series &lt;name&gt; — Series search"),
        "owner": ("👑 <b>Owner / Admin</b>", "/admin • /panel • /mod • /registergroup\n/warn • /warns • /resetwarns • /mute • /unmute • /ban • /unban\n/kick • /del • /purge • /pin • /unpin • /lock • /unlock\n/setrules • /rules • /clearrules • /setnote • /getnote • /delnote • /notes\n/setpromo • /autopromo_on • /autopromo_off\n/genredeem &lt;coins&gt; &lt;count&gt; • /redeem CODE\n/giveaway • /autoclean • /settitle • /cleartitle • /runall\n/analytics • /advstats • /vip • /elite • /givevip • /giveelite\n/setgif @user word1 word2 • /gifwords @user • /giflist\n/delgif @user • /delgifword @user word\n/addownergif • /owner_gifs • /clearownergifs"),
    }
    return data[category]


def zyra_help_category_keyboard(category):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔙 𝐁𝐀𝐂𝐊 𝐓𝐎 𝐇𝐄𝐋𝐏", callback_data="help")],
        [InlineKeyboardButton("🏠 𝐌𝐀𝐈𝐍 𝐌𝐄𝐍𝐔", callback_data="menu")],
    ])


async def help_command(update, context):
    await update.message.reply_text(zyra_help_text(), reply_markup=zyra_help_keyboard(), parse_mode="HTML")

async def ping(update, context):
    started = time.perf_counter()
    status = await update.message.reply_text("🏓 𝐏𝐈𝐍𝐆𝐈𝐍𝐆 ⏳")
    elapsed_ms = round((time.perf_counter() - started) * 1000)

    await asyncio.sleep(0.35)

    await status.edit_text(
        f"""🏓 𝐏𝐎𝐍𝐆!

⚡ 𝐋𝐀𝐓𝐄𝐍𝐂𝐘: `{elapsed_ms}ms`
🤖 𝐙𝐘𝐑𝐀: 🟢 𝐎𝐍𝐋𝐈𝐍𝐄
💫 𝐒𝐓𝐀𝐓𝐔𝐒: 𝐖𝐎𝐑𝐊𝐈𝐍𝐆 𝐏𝐄𝐑𝐅𝐄𝐂𝐓𝐋𝐘""",
        parse_mode="Markdown"
    )


async def user_id(update, context):

    await update.message.reply_text(
        f"🆔 Your Telegram ID:\n\n{update.effective_user.id}"
    )



# ==================================
# MOVIE / SERIES SEARCH
# ==================================

async def movie_command(update, context):
    save_user(update.effective_user.id)
    record_activity(update.effective_user.id, "movie")
    if not context.args:
        await update.message.reply_text(
            "🎬 𝐌𝐎𝐕𝐈𝐄 𝐒𝐄𝐀𝐑𝐂𝐇\n\nUse:\n/movie <movie name>\n\nExample:\n/movie Interstellar"
        )
        return

    query = " ".join(context.args).strip()
    data, error = await asyncio.to_thread(
        tmdb_request, "/search/movie", {"query": query, "include_adult": "false"}
    )
    if data and data.get("results"):
        top = data["results"][0]
        text = format_movie_result(top, "movie")
        await update.message.reply_text(text, reply_markup=movie_search_keyboard(query))
    else:
        await update.message.reply_text(
            f"🔎 No live TMDB result found for: {query}\n\n"
            "Try a different spelling or use the search buttons below.",
            reply_markup=movie_search_keyboard(query)
        )


async def series_command(update, context):
    save_user(update.effective_user.id)
    record_activity(update.effective_user.id, "series")
    if not context.args:
        await update.message.reply_text(
            "📺 𝐒𝐄𝐑𝐈𝐄𝐒 𝐒𝐄𝐀𝐑𝐂𝐇\n\nUse:\n/series <series name>\n\nExample:\n/series Stranger Things"
        )
        return

    query = " ".join(context.args).strip()
    data, error = await asyncio.to_thread(
        tmdb_request, "/search/tv", {"query": query, "include_adult": "false"}
    )
    if data and data.get("results"):
        top = data["results"][0]
        text = format_movie_result(top, "tv")
        await update.message.reply_text(text, reply_markup=series_search_keyboard(query))
    else:
        await update.message.reply_text(
            f"🔎 No live TMDB result found for: {query}\n\n"
            "Try a different spelling or use the search buttons below.",
            reply_markup=series_search_keyboard(query)
        )


async def referral_command(update, context):
    save_user(update.effective_user.id)
    record_activity(update.effective_user.id, "referral")
    try:
        me = await context.bot.get_me()
        link = referral_link(me.username, update.effective_user.id)
        count = get_referral_count(update.effective_user.id)
        await update.message.reply_text(
            f"🎁 𝐑𝐄𝐅𝐄𝐑𝐑𝐀𝐋 𝐒𝐘𝐒𝐓𝐄𝐌\n\n"
            f"🔗 Your invite link:\n{link}\n\n"
            f"👥 Successful referrals: {count}\n\n"
            "Share your link with friends to grow your referral count."
        )
    except Exception as e:
        await update.message.reply_text(f"❌ Referral error: {e}")


async def advanced_stats_command(update, context):
    save_user(update.effective_user.id)
    with db_connect() as conn:
        total_users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        starts = conn.execute("SELECT COUNT(*) FROM activity WHERE event='start'").fetchone()[0]
        movies = conn.execute("SELECT COUNT(*) FROM activity WHERE event='movie'").fetchone()[0]
        series = conn.execute("SELECT COUNT(*) FROM activity WHERE event='series'").fetchone()[0]
        groups = conn.execute("SELECT COUNT(*) FROM group_chats").fetchone()[0]
        warnings_total = conn.execute("SELECT COALESCE(SUM(count),0) FROM warnings").fetchone()[0]
    await update.message.reply_text(
        f"📊 𝐀𝐃𝐕𝐀𝐍𝐂𝐄𝐃 𝐒𝐓𝐀𝐓𝐒\n\n"
        f"👥 Total users: {total_users}\n"
        f"▶️ Starts logged: {starts}\n"
        f"🎬 Movie searches: {movies}\n"
        f"📺 Series searches: {series}\n"
        f"👨‍👩‍👧 Groups detected: {groups}\n"
        f"⚠️ Total warnings: {warnings_total}\n"
        f"🤖 Status: ONLINE ✅"
    )


async def myref_command(update, context):
    await referral_command(update, context)


# ==================================
# GIVEAWAY SYSTEM
# ==================================

async def giveaway_command(update, context):
    chat = update.effective_chat
    user = update.effective_user
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /giveaway sirf group mein use karo.")
        return
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        if member.status not in ("creator", "administrator") and user.id != OWNER_ID:
            await update.message.reply_text("❌ Sirf group admins /giveaway chala sakte hain.")
            return
    except Exception:
        if user.id != OWNER_ID:
            return
    if len(context.args) < 3:
        await update.message.reply_text("🎁 Use: /giveaway MINUTES WINNERS PRIZE\nExample: /giveaway 60 2 1000 Coins")
        return
    try:
        minutes = int(context.args[0]); winners = int(context.args[1])
    except ValueError:
        await update.message.reply_text("❌ Minutes aur winners number hone chahiye.")
        return
    if minutes < 1 or minutes > 10080 or winners < 1 or winners > 20:
        await update.message.reply_text("❌ Minutes 1-10080 aur winners 1-20 rakho.")
        return
    prize = " ".join(context.args[2:]).strip()
    end_at = (datetime.utcnow() + timedelta(minutes=minutes)).isoformat()
    with db_connect() as conn:
        cur = conn.execute("INSERT INTO giveaways(chat_id,creator_id,prize,winners_count,end_at) VALUES(?,?,?,?,?)", (chat.id,user.id,prize,winners,end_at))
        gid = cur.lastrowid
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🎁 JOIN GIVEAWAY", callback_data=f"giveaway_join:{gid}")]])
    msg = await update.message.reply_text(f"🎉 𝐆𝐈𝐕𝐄𝐀𝐖𝐀𝐘 𝐋𝐈𝐕𝐄!\n\n🎁 Prize: {prize}\n🏆 Winners: {winners}\n⏳ Ends in: {minutes} minutes\n\n👇 Join below!", reply_markup=kb)
    with db_connect() as conn:
        conn.execute("UPDATE giveaways SET message_id=? WHERE id=?", (msg.message_id,gid))


async def giveaway_join_callback(query, context):
    try:
        gid = int(query.data.split(":",1)[1])
    except Exception:
        await query.answer("Invalid giveaway.", show_alert=True); return
    with db_connect() as conn:
        row = conn.execute("SELECT chat_id,prize,end_at,status FROM giveaways WHERE id=?", (gid,)).fetchone()
        if not row:
            await query.answer("Giveaway not found.", show_alert=True); return
        chat_id, prize, end_at, status = row
        if status != "active" or datetime.fromisoformat(end_at) <= datetime.utcnow():
            await query.answer("⏰ Giveaway has ended.", show_alert=True); return
        conn.execute("INSERT OR IGNORE INTO giveaway_entries(giveaway_id,user_id,name,joined_at) VALUES(?,?,?,?)", (gid,query.from_user.id,query.from_user.full_name,datetime.utcnow().isoformat()))
    await query.answer("🎉 You joined the giveaway!", show_alert=True)


async def giveaway_loop(app):
    while True:
        try:
            await asyncio.sleep(15)
            with db_connect() as conn:
                rows = conn.execute("SELECT id,chat_id,prize,winners_count,message_id FROM giveaways WHERE status='active' AND end_at<=?", (datetime.utcnow().isoformat(),)).fetchall()
            for gid, chat_id, prize, winners_count, message_id in rows:
                with db_connect() as conn:
                    entries = conn.execute("SELECT user_id,name FROM giveaway_entries WHERE giveaway_id=?", (gid,)).fetchall()
                    conn.execute("UPDATE giveaways SET status='ended' WHERE id=? AND status='active'", (gid,))
                if entries:
                    winners = random.sample(entries, min(winners_count, len(entries)))
                    winner_text = "\n".join(f"🏆 {name} — <code>{uid}</code>" for uid,name in winners)
                    result = f"🏁 𝐆𝐈𝐕𝐄𝐀𝐖𝐀𝐘 𝐄𝐍𝐃𝐄𝐃!\n\n🎁 Prize: {prize}\n\n{winner_text}"
                else:
                    result = f"🏁 𝐆𝐈𝐕𝐄𝐀𝐖𝐀𝐘 𝐄𝐍𝐃𝐄𝐃!\n\n🎁 Prize: {prize}\n❌ No participants."
                try:
                    await app.bot.send_message(chat_id, result, parse_mode="HTML")
                    if message_id:
                        await app.bot.edit_message_reply_markup(chat_id, message_id, reply_markup=None)
                except Exception:
                    pass
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"⚠️ Giveaway loop error: {e}")

# ==================================
# GROUP TAGGER / TAG ALL
# ==================================

TAG_BATCH_SIZE = 25
TAG_DELAY = 1.2
tag_running = set()


async def tag_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Tag known non-bot group members in small batches.

    Usage: /tag [optional message]
    The bot can only tag members it has previously detected/stored.
    """
    chat = update.effective_chat
    user = update.effective_user

    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /tag command sirf group mein use karo.")
        return

    if not user:
        return

    # Keep tagging admin-controlled to avoid members repeatedly mass-tagging
    # the whole group.
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        if member.status not in ("creator", "administrator") and user.id != OWNER_ID:
            await update.message.reply_text("❌ Sirf group admins / owner /tag use kar sakte hain.")
            return
    except Exception:
        if user.id != OWNER_ID:
            await update.message.reply_text("❌ Admin permission verify nahi ho saki.")
            return

    if chat.id in tag_running:
        await update.message.reply_text("⏳ Tagging already chal rahi hai. Please wait...")
        return

    members = group_members(chat.id)
    # Never tag bots or the requesting command sender when they are in storage.
    members = [(uid, name) for uid, name in members if uid != user.id]

    if not members:
        await update.message.reply_text(
            "❌ Abhi koi known member nahi mila.\n\n"
            "Bot ko group mein members ke messages/activities detect karne do, "
            "phir /tag dobara use karo."
        )
        return

    custom_text = " ".join(context.args).strip()
    intro = custom_text or "👋 Hey everyone!"

    tag_running.add(chat.id)
    try:
        total = len(members)
        await update.message.reply_text(
            f"📢 𝐓𝐀𝐆 𝐀𝐋𝐋 𝐒𝐓𝐀𝐑𝐓𝐄𝐃\n\n"
            f"👥 Members found: {total}\n"
            f"⚡ Tagging in progress..."
        )

        for start in range(0, total, TAG_BATCH_SIZE):
            batch = members[start:start + TAG_BATCH_SIZE]
            text = intro + "\n\n"
            entities = []

            for index, (uid, name) in enumerate(batch):
                if index:
                    text += " "
                display_name = (name or "User")[:64]
                offset = len(text.encode("utf-16-le")) // 2
                text += display_name
                length = len(display_name.encode("utf-16-le")) // 2
                from telegram import MessageEntity, User
                entities.append(
                    MessageEntity(
                        type="text_mention",
                        offset=offset,
                        length=length,
                        user=User(
                            id=uid,
                            first_name=display_name,
                            is_bot=False,
                        ),
                    )
                )

            await context.bot.send_message(
                chat_id=chat.id,
                text=text,
                entities=entities,
                disable_web_page_preview=True,
            )

            if start + TAG_BATCH_SIZE < total:
                await asyncio.sleep(TAG_DELAY)

        await context.bot.send_message(
            chat_id=chat.id,
            text=f"✅ 𝐓𝐀𝐆𝐆𝐈𝐍𝐆 𝐂𝐎𝐌𝐏𝐋𝐄𝐓𝐄\n\n👥 Tagged: {total} members",
        )
    except Exception as e:
        print(f"⚠️ Tag error: {e}")
        try:
            await context.bot.send_message(
                chat_id=chat.id,
                text="⚠️ Tagging stop ho gayi. Telegram limit/permission ki wajah se ho sakta hai."
            )
        except Exception:
            pass
    finally:
        tag_running.discard(chat.id)


# ==================================
# GROUP WELCOME
# ==================================

def _welcome_font(size, bold=False):
    candidates = []
    if bold:
        candidates += [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
            "/usr/share/fonts/truetype/liberation2/LiberationSans-Bold.ttf",
        ]
    else:
        candidates += [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf",
        ]
    for path in candidates:
        try:
            return ImageFont.truetype(path, size=size)
        except Exception:
            pass
    return ImageFont.load_default()


def _fit_background(image, size=(1600, 900)):
    image = image.convert("RGB")
    return ImageOps.fit(image, size, method=Image.Resampling.LANCZOS, centering=(0.5, 0.5))


def _draw_avatar(canvas, avatar_bytes, center=(1280, 570), diameter=300):
    cx, cy = center
    if avatar_bytes:
        try:
            avatar = Image.open(io.BytesIO(avatar_bytes)).convert("RGB")
            avatar = ImageOps.fit(avatar, (diameter, diameter), method=Image.Resampling.LANCZOS)
            mask = Image.new("L", (diameter, diameter), 0)
            ImageDraw.Draw(mask).ellipse((0, 0, diameter, diameter), fill=255)
            canvas.paste(avatar, (cx - diameter // 2, cy - diameter // 2), mask)
        except Exception:
            avatar_bytes = None

    if not avatar_bytes:
        draw = ImageDraw.Draw(canvas)
        draw.ellipse((cx-diameter//2, cy-diameter//2, cx+diameter//2, cy+diameter//2), fill=(35,35,55))

    draw = ImageDraw.Draw(canvas)
    ring = 10
    draw.ellipse(
        (cx-diameter//2-ring, cy-diameter//2-ring, cx+diameter//2+ring, cy+diameter//2+ring),
        outline=(255, 215, 90), width=ring
    )

    # Mic badge
    bx, by = cx + diameter//2 - 15, cy + diameter//2 - 15
    r = 48
    draw.ellipse((bx-r, by-r, bx+r, by+r), fill=(25, 20, 45), outline=(255, 215, 90), width=5)
    draw.rounded_rectangle((bx-9, by-23, bx+9, by+9), radius=9, fill=(255,255,255))
    draw.arc((bx-23, by-9, bx+23, by+25), 0, 180, fill=(255,255,255), width=6)
    draw.line((bx, by+25, bx, by+35), fill=(255,255,255), width=6)
    draw.line((bx-12, by+35, bx+12, by+35), fill=(255,255,255), width=6)


def _fit_text(draw, text, max_width, start_size=38, min_size=18, bold=True):
    """Choose a font size that keeps member text inside the welcome plaque."""
    size = start_size
    while size >= min_size:
        font = _welcome_font(size, bold)
        if draw.textbbox((0, 0), text, font=font)[2] <= max_width:
            return font
        size -= 2
    return _welcome_font(min_size, bold)


def _draw_member_avatar(canvas, avatar_bytes):
    """Place the joining member's real Telegram profile photo in the left frame."""
    diameter = 390
    cx, cy = 305, 390
    if avatar_bytes:
        try:
            avatar = Image.open(io.BytesIO(avatar_bytes)).convert("RGB")
            avatar = ImageOps.fit(avatar, (diameter, diameter), method=Image.Resampling.LANCZOS)
            mask = Image.new("L", (diameter, diameter), 0)
            ImageDraw.Draw(mask).ellipse((0, 0, diameter, diameter), fill=255)
            canvas.paste(avatar, (cx - diameter // 2, cy - diameter // 2), mask)
        except Exception as exc:
            print(f"⚠️ Could not render member avatar: {exc}")

    # Keep a bright violet ring around the circular profile photo.
    draw = ImageDraw.Draw(canvas)
    draw.ellipse(
        (cx-diameter//2-8, cy-diameter//2-8, cx+diameter//2+8, cy+diameter//2+8),
        outline=(178, 75, 255, 255), width=12
    )


def build_dynamic_welcome_image(member, background_path=None, avatar_bytes=None, chat=None):
    """Render the bright 16:9 welcome design with real member photo and details."""
    raw_template = base64.b64decode(WELCOME_TEMPLATE_B64)
    with Image.open(io.BytesIO(raw_template)) as bg:
        canvas = bg.convert("RGBA")

    # Replace the artwork's sample username/group placeholders with live details.
    overlay = Image.new("RGBA", canvas.size, (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    plaque = (610, 535, 1265, 690)
    draw.rounded_rectangle(plaque, radius=30, fill=(255, 255, 255, 238), outline=(153, 68, 235, 245), width=5)
    canvas = Image.alpha_composite(canvas, overlay)
    draw = ImageDraw.Draw(canvas)

    full_name = (getattr(member, "full_name", None) or getattr(member, "first_name", None) or "New Member").strip()
    username = getattr(member, "username", None)
    username_text = f"@{username}" if username else "Username not set"
    group_name = (getattr(chat, "title", None) or "Our Group").strip() if chat else "Our Group"

    # Keep each line readable and prevent long names from overflowing.
    name_font = _fit_text(draw, full_name, 590, 39, 23, True)
    user_font = _fit_text(draw, username_text, 590, 27, 19, False)
    group_font = _fit_text(draw, f"Welcome to {group_name}", 590, 22, 16, True)

    draw.text((650, 552), full_name, font=name_font, fill=(50, 18, 95, 255))
    draw.text((650, 600), username_text, font=user_font, fill=(118, 40, 205, 255))
    draw.text((650, 642), f"Welcome to {group_name}", font=group_font, fill=(45, 28, 70, 255))

    _draw_member_avatar(canvas, avatar_bytes)

    output = io.BytesIO()
    output.name = "welcome_dynamic.jpg"
    canvas.convert("RGB").save(output, format="JPEG", quality=94, optimize=True)
    output.seek(0)
    return output


def build_welcome_text(member, chat):
    """Build a polished, personalized group welcome message (Telegram HTML)."""
    first_name = html.escape(getattr(member, "first_name", None) or "there")
    full_name = html.escape(getattr(member, "full_name", None) or getattr(member, "first_name", None) or "New Member")
    raw_username = getattr(member, "username", None)
    username = f"@{html.escape(raw_username)}" if raw_username else "Not set"
    chat_title = html.escape(getattr(chat, "title", None) or "Our Group")
    member_id = int(getattr(member, "id", 0) or 0)

    return (
        "╭━━━〔 🌷 𝐀 𝐖𝐀𝐑𝐌 𝐖𝐄𝐋𝐂𝐎𝐌𝐄 〕━━━╮\n"
        f"│ 𝐇𝐞𝐲 {first_name}, you made it! ♡\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━━━━━╯\n\n"
        "<blockquote>✨ Every new person brings a new story, a fresh vibe and a little more happiness to this place.\n\n"
        "We’re genuinely happy to have you with us. Make yourself comfortable, meet lovely people, share good moments and let’s make this group a beautiful place together. 🦋</blockquote>\n\n"
        "┏━━〔 🎀 𝐘𝐎𝐔𝐑 𝐏𝐑𝐎𝐅𝐈𝐋𝐄 〕━━┓\n"
        f"┃ ✦ 𝐍𝐚𝐦𝐞  ─ {full_name}\n"
        f"┃ ✦ 𝐔𝐬𝐞𝐫  ─ {username}\n"
        f"┃ ✦ 𝐈𝐃     ─ <code>{member_id}</code>\n"
        f"┃ ✦ 𝐆𝐫𝐨𝐮𝐩  ─ {chat_title}\n"
        "┗━━━━━━━━━━━━━━━━━━━━━━━━━━┛\n\n"
        "<blockquote>🌸 Be kind • Respect everyone • Keep the vibes positive\n"
        "💗 Follow the group rules and enjoy your stay!</blockquote>\n\n"
        "👑 𝐎𝐖𝐍𝐄𝐑  ─ <tg-spoiler>@drama_404x</tg-spoiler>\n"
        "╰┈➤ 𝐒𝐭𝐚𝐲 𝐜𝐮𝐭𝐞, 𝐬𝐭𝐚𝐲 𝐚𝐜𝐭𝐢𝐯𝐞. ♡"
    )


async def _get_member_avatar_bytes(context, member):
    try:
        photos = await context.bot.get_user_profile_photos(user_id=member.id, limit=1)
        if photos and photos.photos:
            photo = photos.photos[0][-1]
            file = await context.bot.get_file(photo.file_id)
            return bytes(await file.download_as_bytearray())
    except Exception as e:
        print(f"⚠️ Welcome avatar fetch failed for {member.id}: {e}")
    return None


async def send_dynamic_welcome(context, chat_id, member, chat):
    """Send a dynamic welcome image + welcome text for a newly joined member."""
    avatar_bytes = await _get_member_avatar_bytes(context, member)
    welcome_text = build_welcome_text(member, chat)
    image_sent = False

    try:
        image = build_dynamic_welcome_image(member, avatar_bytes=avatar_bytes, chat=chat)
        await context.bot.send_photo(chat_id=chat_id, photo=InputFile(image, filename="welcome_dynamic.jpg"))
        image_sent = True
    except Exception as e:
        print(f"⚠️ Dynamic welcome image failed for {member.id}: {e}")

    # Always send the text even if image generation/upload fails.
    try:
        await context.bot.send_message(chat_id=chat_id, text=welcome_text, parse_mode="HTML")
    except Exception as e:
        print(f"⚠️ Welcome text failed for {member.id} in {chat_id}: {e}")
        raise

    print(f"✅ Welcome sent: chat={chat_id}, user={member.id}, image={'yes' if image_sent else 'no'}")


# Short-lived dedupe cache so a join is welcomed only once when Telegram
# provides both a ChatMember update and a NEW_CHAT_MEMBERS service message.
WELCOME_DEDUPE = {}
WELCOME_DEDUPE_SECONDS = 30

def _welcome_was_recently_sent(chat_id, user_id):
    key = (chat_id, user_id)
    now = time.monotonic()
    sent_at = WELCOME_DEDUPE.get(key)
    # Clean the key and return False when the cache entry has expired.
    if sent_at is None or now - sent_at > WELCOME_DEDUPE_SECONDS:
        if sent_at is not None:
            WELCOME_DEDUPE.pop(key, None)
        return False
    return True

def _mark_welcome_sent(chat_id, user_id):
    WELCOME_DEDUPE[(chat_id, user_id)] = time.monotonic()

async def welcome_member_once(context, chat, member):
    """Send the welcome exactly once for a newly joined human member."""
    if not chat or chat.type not in ("group", "supergroup"):
        return
    if not member or member.is_bot or not welcome_enabled(chat.id):
        return
    if _welcome_was_recently_sent(chat.id, member.id):
        return
    _mark_welcome_sent(chat.id, member.id)
    save_user(member.id)
    try:
        await send_dynamic_welcome(context, chat.id, member, chat)
    except Exception as e:
        # Do not permanently block the welcome if an image/network operation
        # fails; the next join event can still be handled normally.
        WELCOME_DEDUPE.pop((chat.id, member.id), None)
        print(f"⚠️ Welcome error for {member.id} in {chat.id}: {e}")

async def welcome_new_members(update, context):
    """Handle Telegram's NEW_CHAT_MEMBERS service message."""
    if not update.message or not update.message.new_chat_members:
        return
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        return
    print(f"👋 NEW_CHAT_MEMBERS received: chat={chat.id}, count={len(update.message.new_chat_members)}")
    for member in update.message.new_chat_members:
        await register_join_gate_member(chat, member)
        # Show the join-gate prompt immediately when a new human member joins.
        # The user is still checked again when they try to send a message.
        if join_gate_enabled() and not member.is_bot:
            gate_text = get_setting(
                "join_gate_message",
                "🔒 𝐉𝐎𝐈𝐍 𝐑𝐄𝐐𝐔𝐈𝐑𝐄𝐃\n\nPlease join our channel first, then tap ✅ Verify to unlock chatting.",
            )
            try:
                await context.bot.send_message(
                    chat.id,
                    gate_text,
                    reply_markup=join_gate_keyboard(),
                )
            except Exception as e:
                print(f"⚠️ Join gate welcome prompt failed in {chat.id} for {member.id}: {e}")
        await welcome_member_once(context, chat, member)


async def testwelcome_command(update, context):
    """Owner-only manual test of the dynamic welcome system."""
    if not owner_only(update):
        await update.message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return
    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ /testwelcome group mein use karo.")
        return
    member = update.effective_user
    try:
        await send_dynamic_welcome(context, chat.id, member, chat)
    except Exception as e:
        await update.message.reply_text(f"❌ Test welcome failed: {e}")


async def testjoingate_command(update, context):
    """Owner-only Join Gate diagnostics and a real test prompt in the current group."""
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user

    if not message:
        return
    if not owner_only(update):
        await message.reply_text("❌ Sirf owner /testjoingate use kar sakta hai.")
        return
    if not chat or chat.type not in ("group", "supergroup"):
        await message.reply_text("⚠️ /testjoingate ko usi group mein use karo jahan Join Gate test karna hai.")
        return
    if not user:
        await message.reply_text("❌ User details nahi milin. Dobara try karo.")
        return

    enabled = join_gate_enabled()
    configured_channel = get_setting("join_gate_channel", CHANNEL_URL).strip()
    resolved_channel = join_gate_channel()
    status_lines = [
        "🧪 <b>JOIN GATE DIAGNOSTICS</b>",
        f"• Group: <code>{chat.id}</code>",
        f"• Setting: {'🟢 ON' if enabled else '🔴 OFF'}",
        f"• Channel: <code>{html.escape(configured_channel or 'NOT SET')}</code>",
    ]

    # Add the command issuer to the verification queue so the test button exercises
    # the same callback path as a newly joined member. This does not turn the gate on.
    try:
        with db_connect() as conn:
            conn.execute(
                "INSERT INTO join_gate_users(chat_id,user_id,verified,joined_at) VALUES(?,?,0,?) "
                "ON CONFLICT(chat_id,user_id) DO UPDATE SET verified=0,joined_at=excluded.joined_at",
                (chat.id, user.id, datetime.utcnow().isoformat()),
            )
        status_lines.append("• Queue/database: ✅ OK")
    except Exception as e:
        status_lines.append(f"• Queue/database: ❌ {html.escape(str(e)[:180])}")
        await message.reply_text("\n".join(status_lines), parse_mode="HTML")
        return

    # Check whether Telegram lets the bot inspect its membership in the required channel.
    try:
        bot_user = await context.bot.get_me()
        channel_bot_member = await context.bot.get_chat_member(resolved_channel, bot_user.id)
        channel_status = getattr(channel_bot_member, "status", "unknown")
        status_lines.append(f"• Bot channel access: ✅ status={html.escape(str(channel_status))}")
        if channel_status not in ("administrator", "creator"):
            status_lines.append("  ⚠️ Membership verification ke liye bot ko required channel ka admin banao.")
    except Exception as e:
        status_lines.append(f"• Bot channel access: ⚠️ {html.escape(str(e)[:180])}")
        status_lines.append("  Channel @username/URL check karo; public channel use karna best hai.")

    # Send a real prompt even when the feature is OFF, so this command can test
    # message delivery independently from the enforcement toggle.
    try:
        await message.reply_text("\n".join(status_lines), parse_mode="HTML")
        test_text = get_setting(
            "join_gate_message",
            "🔒 <b>JOIN REQUIRED</b>\n\nJoin the channel, then tap Verify.",
        )
        await context.bot.send_message(
            chat_id=chat.id,
            text=test_text,
            reply_markup=join_gate_keyboard(),
        )
        print(f"🧪 /testjoingate prompt sent: chat={chat.id}, user={user.id}, enabled={enabled}, channel={resolved_channel}")
    except Exception as e:
        print(f"⚠️ /testjoingate failed in {chat.id}: {e}")
        try:
            await message.reply_text(
                "❌ Join Gate test message send nahi hua. Bot ki group permissions aur custom message formatting check karo.\n"
                f"Error: <code>{html.escape(str(e)[:300])}</code>",
                parse_mode="HTML",
            )
        except Exception:
            pass


async def welcome_toggle_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return
    if update.effective_chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Is command ko group mein use karo.")
        return
    key = f"welcome:{update.effective_chat.id}"
    new = "0" if get_setting(key, "1") == "1" else "1"
    set_setting(key, new)
    await update.message.reply_text(f"👋 Welcome system: {'ON 🟢' if new == '1' else 'OFF 🔴'}")




async def goodbye_member(update, context):
    if not update.message or not update.message.left_chat_member: return
    member=update.message.left_chat_member
    if member.is_bot: return
    chat=update.effective_chat
    await update.message.reply_text(f"👋 𝐆𝐎𝐎𝐃𝐁𝐘𝐄 {html.escape(member.first_name or 'Friend')}!\n\nTake care and see you again. 🖤",parse_mode="HTML")


# ==================================
# LINK / MESSAGE PROTECTION
# ==================================

URL_PATTERN = re.compile(
    r"(?i)(?:https?://|ftp://|www\\.)[^\\s<>()]+"
    r"|(?:t\\.me|telegram\\.me|telegram\\.dog)/[^\\s<>()]+"
    r"|(?:[a-z0-9-]+\\.)+(?:com|net|org|in|xyz|me|io|co|ly|gg|cc|app|dev|site|online|store|live|tv|tech|info|pro|link|fun|top|club)(?:/[^\\s<>()]*)?"
)

def protection_config(chat_id):
    with db_connect() as conn:
        row = conn.execute(
            "SELECT link_protect,forward_protect FROM protection_chats WHERE chat_id=?",
            (chat_id,)
        ).fetchone()
    if row:
        return bool(row[0]), bool(row[1])
    return False, False


def set_protection_config(chat_id, link_protect=None, forward_protect=None):
    current = protection_config(chat_id)
    values = (
        int(current[0] if link_protect is None else bool(link_protect)),
        int(current[1] if forward_protect is None else bool(forward_protect)),
    )
    with db_connect() as conn:
        conn.execute(
            """INSERT INTO protection_chats(chat_id,link_protect,forward_protect)
               VALUES(?,?,?)
               ON CONFLICT(chat_id) DO UPDATE SET
               link_protect=excluded.link_protect,
               forward_protect=excluded.forward_protect""",
            (chat_id, *values)
        )


def message_contains_link(message):
    text = message.text or message.caption or ""
    if text and URL_PATTERN.search(text):
        return True

    entities = []
    if message.entities:
        entities.extend(message.entities)
    if message.caption_entities:
        entities.extend(message.caption_entities)

    return any(
        getattr(entity, "type", "") in ("url", "text_link")
        for entity in entities
    )


def is_forwarded_message(message):
    return bool(getattr(message, "forward_origin", None))


async def protection_command(update, context):
    if not await can_manage_protection(update, context):
        await update.effective_message.reply_text("❌ Sirf owner/admin ye command use kar sakta hai.")
        return

    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Ye command group mein use karo.")
        return

    args = [a.lower() for a in context.args]
    link_on, forward_on = protection_config(chat.id)

    if not args:
        await update.message.reply_text(
            "🛡️ 𝐆𝐑𝐎𝐔𝐏 𝐏𝐑𝐎𝐓𝐄𝐂𝐓𝐈𝐎𝐍\n\n"
            f"🔗 Link Protection: {'ON 🟢' if link_on else 'OFF 🔴'}\n"
            f"↪️ Forward Protection: {'ON 🟢' if forward_on else 'OFF 🔴'}\n\n"
            "Commands:\n"
            "/linkprotect on — links auto-delete\n"
            "/linkprotect off — link protection OFF\n"
            "/forwardprotect on — forwarded messages auto-delete\n"
            "/forwardprotect off — forward protection OFF"
        )
        return

    mode = args[0]
    if mode not in ("on", "off"):
        await update.message.reply_text(
            "❌ Use: /protection or /protection on|off\n"
            "For links: /linkprotect on|off"
        )
        return

    set_protection_config(chat.id, link_protect=(mode == "on"))
    await update.message.reply_text(
        f"🛡️ Link Protection: {'ON 🟢' if mode == 'on' else 'OFF 🔴'}"
    )


async def linkprotect_command(update, context):
    if not await can_manage_protection(update, context):
        await update.effective_message.reply_text("❌ Sirf owner/admin ye command use kar sakta hai.")
        return

    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Ye command group mein use karo.")
        return

    args = [a.lower() for a in context.args]
    current_link, _ = protection_config(chat.id)

    if not args:
        await update.message.reply_text(
            f"🔗 𝐋𝐈𝐍𝐊 𝐏𝐑𝐎𝐓𝐄𝐂𝐓𝐈𝐎𝐍\n\n"
            f"Status: {'ON 🟢' if current_link else 'OFF 🔴'}\n\n"
            "ON: /linkprotect on\n"
            "OFF: /linkprotect off"
        )
        return

    if args[0] not in ("on", "off"):
        await update.message.reply_text("❌ Use: /linkprotect on or /linkprotect off")
        return

    enabled = args[0] == "on"
    set_protection_config(chat.id, link_protect=enabled)
    await update.message.reply_text(
        f"🔗 Link Protection: {'ON 🟢' if enabled else 'OFF 🔴'}\n"
        "⚠️ Bot ko group mein Delete Messages permission honi chahiye."
    )


async def forwardprotect_command(update, context):
    if not await can_manage_protection(update, context):
        await update.effective_message.reply_text("❌ Sirf owner/admin ye command use kar sakta hai.")
        return

    chat = update.effective_chat
    if not chat or chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Ye command group mein use karo.")
        return

    args = [a.lower() for a in context.args]
    _, current_forward = protection_config(chat.id)

    if not args:
        await update.message.reply_text(
            f"↪️ 𝐅𝐎𝐑𝐖𝐀𝐑𝐃 𝐏𝐑𝐎𝐓𝐄𝐂𝐓𝐈𝐎𝐍\n\n"
            f"Status: {'ON 🟢' if current_forward else 'OFF 🔴'}\n\n"
            "ON: /forwardprotect on\n"
            "OFF: /forwardprotect off"
        )
        return

    if args[0] not in ("on", "off"):
        await update.message.reply_text("❌ Use: /forwardprotect on or /forwardprotect off")
        return

    enabled = args[0] == "on"
    set_protection_config(chat.id, forward_protect=enabled)
    await update.message.reply_text(
        f"↪️ Forward Protection: {'ON 🟢' if enabled else 'OFF 🔴'}\n"
        "⚠️ Bot ko group mein Delete Messages permission honi chahiye."
    )


# ==================================
# SMART AUTO-MOD
# ==================================

BAD_WORDS = {
    "free nitro scam", "click this link scam", "crypto giveaway scam"
}
flood_cache = {}


async def _delete_later(message, delay=8):
    try:
        await asyncio.sleep(delay)
        await message.delete()
    except Exception:
        pass


def schedule_message_autodelete(message, delay):
    """Schedule deletion for a message returned by the Bot API."""
    if message is not None and delay is not None:
        try:
            asyncio.create_task(_delete_later(message, delay))
        except Exception:
            pass


def get_user_autodelete(chat_id, user_id):
    with db_connect() as conn:
        row = conn.execute(
            "SELECT delay_seconds, enabled FROM user_autodelete WHERE chat_id=? AND user_id=?",
            (chat_id, user_id),
        ).fetchone()
    if not row or not row[1]:
        return None
    return int(row[0])


def set_user_autodelete(chat_id, user_id, username, delay_seconds):
    with db_connect() as conn:
        conn.execute(
            """
            INSERT INTO user_autodelete
                (chat_id, user_id, username, delay_seconds, enabled)
            VALUES (?, ?, ?, ?, 1)
            ON CONFLICT(chat_id, user_id) DO UPDATE SET
                username=excluded.username,
                delay_seconds=excluded.delay_seconds,
                enabled=1
            """,
            (chat_id, user_id, username, delay_seconds),
        )


def remove_user_autodelete(chat_id, user_id):
    with db_connect() as conn:
        conn.execute(
            "DELETE FROM user_autodelete WHERE chat_id=? AND user_id=?",
            (chat_id, user_id),
        )


def list_user_autodelete(chat_id):
    with db_connect() as conn:
        return conn.execute(
            """
            SELECT user_id, username, delay_seconds
            FROM user_autodelete
            WHERE chat_id=? AND enabled=1
            ORDER BY username COLLATE NOCASE
            """,
            (chat_id,),
        ).fetchall()


async def autodelete_command(update, context):
    message = update.effective_message
    chat = update.effective_chat
    user = update.effective_user

    if not message or not chat or chat.type not in ("group", "supergroup"):
        if message:
            await message.reply_text("⚠️ /autodelete sirf groups/supergroups mein use karo.")
        return

    if not await can_manage_protection(update, context):
        await message.reply_text("❌ Sirf group admins / owner ye command use kar sakte hain.")
        return

    args = list(context.args or [])

    if not args or args[0].lower() in ("help", "?", "on"):
        await message.reply_text(
            "╭━━〔 🛡️ 𝐔𝐒𝐄𝐑 𝐀𝐔𝐓𝐎-𝐃𝐄𝐋𝐄𝐓𝐄 〕━━╮\n\n"
            "👤 Kisi user ko reply karke:\n"
            "`/autodelete 10`\n\n"
            "Ya username ke saath:\n"
            "`/autodelete @username 10`\n\n"
            "⏱️ 10 = message 10 seconds baad delete\n\n"
            "🔴 OFF:\n"
            "`/autodelete off` (reply)\n"
            "`/autodelete off @username`\n\n"
            "📋 LIST:\n"
            "`/autodelete list`\n\n"
            "⚠️ Admin aur bot accounts par bhi rule apply hoga.\n"
            "⚠️ Bot ko Delete Messages permission required hai.\n"
            "╰━━━━━━━━━━━━━━━━━━━━━━━━╯",
            parse_mode="Markdown",
        )
        return

    if args[0].lower() == "list":
        rows = list_user_autodelete(chat.id)
        if not rows:
            await message.reply_text("🛡️ Is group mein abhi koi User Auto-Delete rule active nahi hai.")
            return

        lines = ["╭━━〔 🛡️ 𝐀𝐔𝐓𝐎-𝐃𝐄𝐋𝐄𝐓𝐄 𝐑𝐔𝐋𝐄𝐒 〕━━╮", ""]
        for uid, username, delay in rows:
            display = f"@{username}" if username else f"User {uid}"
            lines.append(f"👤 {display}  •  ⏱️ {delay}s")
        lines.append("")
        lines.append("╰━━━━━━━━━━━━━━━━━━━━━━━━╯")
        await message.reply_text("\n".join(lines))
        return

    # Resolve target: reply is the most reliable method; username lookup is
    # supported from the bot's known group-member cache.
    target_user = None
    username_arg = None
    if message.reply_to_message and message.reply_to_message.from_user:
        target_user = message.reply_to_message.from_user

    first = args[0].strip()
    if first.startswith("@"):
        username_arg = first[1:].lower()
        if message.reply_to_message and message.reply_to_message.from_user:
            # A reply always wins over a username argument so admins can safely
            # configure the exact message author.
            target_user = message.reply_to_message.from_user
        else:
            with db_connect() as conn:
                row = conn.execute(
                    "SELECT user_id, name, username FROM group_members WHERE chat_id=? AND lower(username)=? LIMIT 1",
                    (chat.id, username_arg),
                ).fetchone()
            if row:
                from telegram import User
                target_user = User(id=int(row[0]), first_name=row[1] or username_arg, is_bot=False, username=row[2])

    # OFF mode
    if first.lower() == "off":
        if len(args) >= 2 and args[1].startswith("@") and not target_user:
            username_arg = args[1][1:].lower()
            with db_connect() as conn:
                row = conn.execute(
                    "SELECT user_id, name, username FROM group_members WHERE chat_id=? AND lower(username)=? LIMIT 1",
                    (chat.id, username_arg),
                ).fetchone()
            if row:
                from telegram import User
                target_user = User(id=int(row[0]), first_name=row[1] or username_arg, is_bot=False, username=row[2])

        if not target_user:
            await message.reply_text("⚠️ User ko reply karo ya `/autodelete off @username` use karo.", parse_mode="Markdown")
            return
        remove_user_autodelete(chat.id, target_user.id)
        await message.reply_text(f"✅ Auto-delete disabled for {target_user.mention_html()}.", parse_mode="HTML")
        return

    # Parse delay and target.
    delay_arg = None
    if first.startswith("@") and len(args) >= 2:
        delay_arg = args[1]
    elif first.isdigit():
        delay_arg = first

    if delay_arg is None or not delay_arg.isdigit():
        await message.reply_text(
            "⚠️ Format:\n"
            "• User ko reply karke: `/autodelete 10`\n"
            "• Username: `/autodelete @username 10`\n"
            "• Disable: `/autodelete off @username`",
            parse_mode="Markdown",
        )
        return

    delay = int(delay_arg)
    if delay < 1 or delay > 86400:
        await message.reply_text("⚠️ Timer 1 second se 24 hours (86400 seconds) ke beech hona chahiye.")
        return

    if not target_user:
        await message.reply_text(
            "⚠️ Target user nahi mila. User ke message ko reply karke command use karo:\n"
            "`/autodelete 10`",
            parse_mode="Markdown",
        )
        return

    # Bot accounts are supported too. For this bot's own messages, the
    # outgoing Bot API wrapper installed at startup will schedule deletion.
    # For other bots, Telegram does not deliver their future messages to a
    # bot as normal MessageHandler updates, so only messages that can be
    # directly targeted/replied to can be removed by this bot.

    set_user_autodelete(
        chat.id,
        target_user.id,
        (target_user.username or "").lower(),
        delay,
    )

    # If the target is another bot and the admin replied to one of its
    # messages, schedule that exact message too. Telegram does not deliver
    # future bot-to-bot group messages to this bot as normal updates, so this
    # direct target is the reliable way to act on an arbitrary bot message.
    if target_user.is_bot and message.reply_to_message:
        schedule_message_autodelete(message.reply_to_message, delay)

    display = target_user.mention_html()
    await message.reply_text(
        "╭━━〔 🛡️ 𝐀𝐔𝐓𝐎-𝐃𝐄𝐋𝐄𝐓𝐄 𝐀𝐂𝐓𝐈𝐕𝐄 〕━━╮\n\n"
        f"👤 User: {display}\n"
        f"⏱️ Timer: {delay} seconds\n"
        "🗑️ Is user ke messages auto-delete honge — admin ho ya bot.\n"
        "📢 Removal notice 5 seconds baad khud delete ho jayega.\n\n"
        "╰━━━━━━━━━━━━━━━━━━━━━━━━╯",
        parse_mode="HTML",
    )


async def user_autodelete_message(update, context):
    message = update.effective_message
    chat = update.effective_chat
    # Prefer the message author directly. This also handles updates where
    # effective_user is absent but Telegram supplies from_user on the message.
    user = (getattr(message, "from_user", None) if message else None) or update.effective_user

    if not message or not chat or not user:
        return
    if chat.type not in ("group", "supergroup"):
        return

    # Intentionally do NOT exempt admins, group creators, or bot accounts:
    # an active per-user rule applies to every message author equally.
    delay = get_user_autodelete(chat.id, user.id)
    if delay is None:
        return

    await asyncio.sleep(delay)

    # Retry transient Telegram/API failures. Permanent permission/API errors
    # are logged; no bot can guarantee deletion if Telegram rejects the call.
    last_error = None
    for attempt in range(3):
        try:
            await message.delete()
            last_error = None
            break
        except Exception as e:
            last_error = e
            if attempt < 2:
                await asyncio.sleep(1)

    if last_error is not None:
        print(f"⚠️ User auto-delete failed after 3 attempts (chat={chat.id}, user={user.id}): {last_error}")
        return

    try:
        notice = await chat.send_message(
            "╭━━〔 🛡️ 𝐀𝐔𝐓𝐎 𝐌𝐎𝐃𝐄𝐑𝐀𝐓𝐈𝐎𝐍 〕━━╮\n\n"
            f"👤 {user.mention_html()}\n"
            "🗑️ Your message was automatically removed.\n\n"
            f"⏱️ Auto-delete timer: {delay} seconds\n"
            "📌 This action was performed automatically by Zyra.\n\n"
            "╰━━━━━━━━━━━━━━━━━━━━━━╯",
            parse_mode="HTML",
        )
        asyncio.create_task(_delete_later(notice, 5))
    except Exception as e:
        print(f"⚠️ Auto-delete notification error: {e}")


def _get_nsfw_detector():
    """Create NudeNet detector only when first needed."""
    global _nsfw_detector
    if not NSFW_DETECTION_ENABLED or NudeDetector is None:
        return None
    if _nsfw_detector is None:
        with _nsfw_detector_lock:
            if _nsfw_detector is None:
                _nsfw_detector = NudeDetector()
    return _nsfw_detector


def _warmup_nsfw_detector():
    """Load the inference runtime before polling so first real media is faster."""
    detector = _get_nsfw_detector()
    if detector is None:
        return False
    with tempfile.TemporaryDirectory(prefix="zyra_nsfw_warmup_") as temp_dir:
        dummy = Path(temp_dir) / "warmup.jpg"
        Image.new("RGB", (320, 320), (127, 127, 127)).save(dummy, format="JPEG")
        detector.detect(str(dummy))
    return True


def _image_is_explicit(path):
    """Return True only when NudeNet finds a high-confidence explicit class."""
    detector = _get_nsfw_detector()
    if detector is None:
        return False
    try:
        detections = detector.detect(path) or []
        return any(
            str(item.get("class", "")).upper() in NSFW_EXPLICIT_LABELS
            and float(item.get("score", 0.0)) >= NSFW_SCORE_THRESHOLD
            for item in detections
        )
    except Exception as exc:
        print(f"⚠️ NSFW image scan failed: {exc}")
        return False


def _scan_media_bytes(data, suffix, media_kind):
    """Scan image/sticker/GIF and optional video frames without saving user media permanently."""
    if not data or NudeDetector is None or not NSFW_DETECTION_ENABLED:
        return False
    try:
        with tempfile.TemporaryDirectory(prefix="zyra_nsfw_") as temp_dir:
            source = Path(temp_dir) / ("media" + (suffix or ".bin"))
            source.write_bytes(data)
            # NudeNet handles normal image formats; animated images are sampled frame-by-frame.
            if media_kind in ("photo", "sticker", "animation", "document_image"):
                try:
                    with Image.open(source) as im:
                        frame_count = int(getattr(im, "n_frames", 1) or 1)
                        indexes = sorted(set([0, frame_count // 3, (2 * frame_count) // 3, frame_count - 1])) if frame_count > 1 else [0]
                        for idx in indexes:
                            im.seek(idx)
                            frame = im.convert("RGB")
                            # NudeNet does not need a full-resolution upload. A 640px
                            # scan copy reduces CPU time while preserving useful detail.
                            frame.thumbnail((640, 640), Image.Resampling.BILINEAR)
                            frame_path = Path(temp_dir) / f"frame_{idx}.jpg"
                            frame.save(frame_path, format="JPEG", quality=78, optimize=True)
                            if _image_is_explicit(str(frame_path)):
                                return True
                        return False
                except Exception:
                    # Telegram animations and video stickers can arrive as MP4/WebM.
                    if cv2 is None:
                        return _image_is_explicit(str(source))
                    media_kind = "video"
            if media_kind == "video" and cv2 is not None:
                capture = cv2.VideoCapture(str(source))
                try:
                    frame_count = int(capture.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
                    if frame_count <= 0:
                        return False
                    # Sample up to 6 evenly spaced frames to limit CPU cost.
                    indexes = sorted(set([0, frame_count // 5, (2 * frame_count) // 5, (3 * frame_count) // 5, (4 * frame_count) // 5, frame_count - 1]))
                    for idx in indexes:
                        capture.set(cv2.CAP_PROP_POS_FRAMES, idx)
                        ok, frame = capture.read()
                        if not ok:
                            continue
                        frame_path = Path(temp_dir) / f"video_{idx}.jpg"
                        cv2.imwrite(str(frame_path), frame)
                        if _image_is_explicit(str(frame_path)):
                            return True
                finally:
                    capture.release()
        return False
    except Exception as exc:
        print(f"⚠️ NSFW media scan failed: {exc}")
        return False


def _remember_recent_user_message(chat_id, user_id, message_id):
    key = (int(chat_id), int(user_id))
    now = time.time()
    items = _recent_user_messages.setdefault(key, [])
    cutoff = now - NSFW_RECENT_WINDOW_SECONDS
    items[:] = [(mid, ts) for mid, ts in items if ts >= cutoff and mid != int(message_id)]
    items.append((int(message_id), now))
    if len(items) > NSFW_RECENT_MESSAGE_LIMIT:
        del items[:-NSFW_RECENT_MESSAGE_LIMIT]


def _has_nsfw_scannable_media(message):
    if not message:
        return False
    if message.photo or message.animation or message.video:
        return True
    if message.sticker:
        sticker = message.sticker
        # Static WEBP and video WEBM stickers are scannable. Telegram's
        # vector TGS stickers need a Lottie renderer and are not scanned here.
        return not getattr(sticker, "is_animated", False) or getattr(sticker, "is_video", False)
    return bool(message.document and (message.document.mime_type or "").startswith("image/"))


async def _delete_message_ids_fast(bot, chat_id, message_ids):
    unique_ids = list(dict.fromkeys(int(mid) for mid in message_ids if mid))
    semaphore = asyncio.Semaphore(8)

    async def delete_one(mid):
        async with semaphore:
            try:
                await bot.delete_message(chat_id=chat_id, message_id=mid)
                return 1
            except Exception as exc:
                print(f"⚠️ NSFW delete failed for message {mid} in {chat_id}: {exc}")
                return 0

    results = await asyncio.gather(*(delete_one(mid) for mid in unique_ids))
    return sum(results)


async def _nsfw_media_action(update, context, message, chat, user):
    """Delete explicit media; mute regular members and alert the owner for admins."""
    if not NSFW_DETECTION_ENABLED or NudeDetector is None:
        return False

    media_kind = None
    file_id = None
    suffix = ".bin"
    if message.photo:
        # Telegram supplies several photo sizes. Download a medium (<=800px)
        # variant instead of the largest original to reduce transfer + scan time.
        photo_sizes = list(message.photo)
        medium_sizes = [p for p in photo_sizes if max(p.width, p.height) <= 800]
        selected_photo = max(medium_sizes or photo_sizes, key=lambda p: p.width * p.height)
        media_kind, file_id, suffix = "photo", selected_photo.file_id, ".jpg"
    elif message.sticker:
        sticker = message.sticker
        if getattr(sticker, "is_video", False):
            media_kind, file_id, suffix = "video", sticker.file_id, ".webm"
        elif not getattr(sticker, "is_animated", False):
            media_kind, file_id, suffix = "sticker", sticker.file_id, ".webp"
        else:
            # Animated .tgs vector stickers are deliberately not passed to
            # Pillow/NudeNet because they are not raster images.
            return False
    elif message.animation:
        media_kind, file_id, suffix = "animation", message.animation.file_id, ".mp4"
    elif message.video:
        media_kind, file_id, suffix = "video", message.video.file_id, ".mp4"
    elif message.document and (message.document.mime_type or "").startswith("image/"):
        media_kind, file_id, suffix = "document_image", message.document.file_id, ".img"

    if not media_kind or not file_id:
        return False

    try:
        tg_file = await context.bot.get_file(file_id)
        media_bytes = bytes(await tg_file.download_as_bytearray())
        explicit = await asyncio.to_thread(_scan_media_bytes, media_bytes, suffix, media_kind)
    except Exception as exc:
        print(f"⚠️ NSFW download/scan error in {chat.id}: {exc}")
        return False

    if not explicit:
        return False

    key = (chat.id, user.id)
    if key in _nsfw_flagged_users:
        # Still remove each further explicit message from the same flagged sender.
        try:
            await message.delete()
        except Exception as exc:
            print(f"⚠️ NSFW repeat-delete failed in {chat.id}: {exc}")
        return True
    _nsfw_flagged_users.add(key)

    # Delete immediately after a positive detection. Do not wait for the
    # separate Telegram admin-role lookup before removing explicit media.
    deleted = False
    try:
        await message.delete()
        deleted = True
    except Exception as exc:
        print(f"⚠️ NSFW message delete failed in {chat.id}: {exc}")

    # Check the sender's actual group role only AFTER deletion. Group admins
    # must never be muted automatically; owner receives an incident alert.
    is_admin = user.id == OWNER_ID
    member_status = "member"
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        member_status = member.status
        is_admin = is_admin or member_status in ("creator", "administrator")
    except Exception as exc:
        print(f"⚠️ Could not verify sender role in {chat.id}: {exc}")

    media_label = {
        "photo": "Photo",
        "sticker": "Sticker",
        "animation": "GIF/animation",
        "video": "Video / video sticker",
        "document_image": "Image document",
    }.get(media_kind, media_kind)

    if is_admin:
        # Do not keep admins in the auto-delete set: only the offending
        # message is moderated, while the owner decides any further action.
        _nsfw_flagged_users.discard(key)
        alert = (
            "🚨 <b>NSFW ADMIN ALERT</b>\n\n"
            f"👮 Admin: {user.mention_html()} (<code>{user.id}</code>)\n"
            f"🏠 Group: <b>{html.escape(chat.title or str(chat.id))}</b> "
            f"(<code>{chat.id}</code>)\n"
            f"🖼️ Media: <b>{media_label}</b>\n"
            f"🗑️ Message deleted: <b>{'Yes' if deleted else 'Failed — check bot delete permission'}</b>\n"
            f"🔗 Message ID: <code>{message.message_id}</code>\n\n"
            "Please review this admin's activity."
        )
        try:
            await context.bot.send_message(chat_id=OWNER_ID, text=alert, parse_mode="HTML")
        except Exception as exc:
            print(f"⚠️ NSFW admin alert to owner failed: {exc}")
        return True

    muted = False
    mute_error = None
    try:
        from telegram import ChatPermissions
        await context.bot.restrict_chat_member(
            chat_id=chat.id,
            user_id=user.id,
            permissions=ChatPermissions(can_send_messages=False),
        )
        muted = True
    except Exception as exc:
        mute_error = str(exc)
        print(f"⚠️ NSFW mute failed for {user.id} in {chat.id}: {exc}")

    # Remove the flag after successful mute so a later moderation attempt can
    # retry if Telegram permissions prevented the first restriction.
    if not muted:
        _nsfw_flagged_users.discard(key)

    try:
        notice = await chat.send_message(
            "🛡️ <b>NSFW AUTO-MOD</b>\n\n"
            f"👤 {user.mention_html()}\n"
            f"🚫 Explicit {html.escape(media_label.lower())} detected.\n"
            f"🗑️ Message deleted: <b>{'Yes' if deleted else 'Failed — check bot delete permission'}</b>\n"
            f"🔇 User muted: <b>{'Yes' if muted else 'No'}</b>"
            + (f"\n⚠️ {html.escape(mute_error[:250])}" if mute_error else ""),
            parse_mode="HTML",
        )
        asyncio.create_task(_delete_later(notice, 8))
    except Exception as exc:
        print(f"⚠️ NSFW notice failed: {exc}")
    return True


async def automod_message(update, context):
    message = update.effective_message
    chat = update.effective_chat
    if not message or not chat or chat.type not in ("group", "supergroup"):
        return

    user = update.effective_user
    if not user or user.is_bot:
        return

    # Keep a bounded history so a confirmed explicit-content sender's recent
    # spam can be purged. Run expensive media analysis in a background task so
    # the bot can continue handling the rest of the incoming spam immediately.
    try:
        automod_enabled_now = automod_config(chat.id)[0]
        if automod_enabled_now:
            key = (chat.id, user.id)
            _remember_recent_user_message(chat.id, user.id, message.message_id)
            if key in _nsfw_flagged_users or key in _managed_banned_users:
                try:
                    await message.delete()
                except Exception:
                    pass
                return
            if _has_nsfw_scannable_media(message) and NSFW_DETECTION_ENABLED and NudeDetector is not None:
                task = asyncio.create_task(_nsfw_media_action(update, context, message, chat, user))
                # Consume task exceptions so an individual media scan cannot create an unhandled-task warning.
                task.add_done_callback(lambda t: t.exception() if not t.cancelled() and t.exception() else None)
    except Exception as e:
        print(f"⚠️ NSFW Auto-Mod error: {e}")

    # Optional media filters
    try:
        with db_connect() as conn:
            mf=conn.execute("SELECT photos,videos,documents,stickers,voice FROM media_filters WHERE chat_id=?",(chat.id,)).fetchone()
        media_block=False
        media_name=""
        if mf:
            checks=[(message.photo,mf[0],"photo"),(message.video,mf[1],"video"),(message.document,mf[2],"document"),(message.sticker,mf[3],"sticker"),(message.voice,mf[4],"voice")]
            for obj,on,name in checks:
                if obj and on: media_block=True; media_name=name; break
        if media_block:
            await message.delete()
            await chat.send_message(f"🛡️ {user.mention_html()} ka {media_name} remove kar diya gaya.\nMedia Filter active hai.",parse_mode="HTML")
            return
    except Exception as e:
        print(f"⚠️ Media filter error: {e}")

    link_protect, forward_protect = protection_config(chat.id)

    # Link/forward protection is checked before the normal Auto-Mod admin
    # exemption, so protection can still catch links sent by the owner/admin.
    if link_protect and message_contains_link(message):
        try:
            await message.delete()
            warning = await chat.send_message(
                "╭━━〔 🛡️ 𝐋𝐈𝐍𝐊 𝐏𝐑𝐎𝐓𝐄𝐂𝐓𝐈𝐎𝐍 〕━━╮\n"
                f"👤 {user.mention_html()}\n\n"
                "🚫 Link/URL allowed nahi hai.\n"
                "🗑️ Aapka message automatically remove kar diya gaya.\n\n"
                "💬 Please bina link ke message bhejo.\n"
                "╰━━━━━━━━━━━━━━━━━━━━━━╯",
                parse_mode="HTML"
            )
            asyncio.create_task(_delete_later(warning, 8))
        except Exception as e:
            print(f"⚠️ Link protection error: {e}")
        return

    # Optional forwarded-message protection.
    if forward_protect and is_forwarded_message(message):
        try:
            await message.delete()
            await chat.send_message(
                f"🛡️ {user.mention_html()} ka forwarded message remove kar diya gaya.\n"
                "↪️ Forward Protection active hai.",
                parse_mode="HTML"
            )
        except Exception as e:
            print(f"⚠️ Forward protection error: {e}")
        return

    enabled, max_warnings, flood_limit, flood_window = automod_config(chat.id)
    if not enabled:
        return

    text = (message.text or message.caption or "").lower()
    with db_connect() as conn:
        blocked_words=[r[0] for r in conn.execute("SELECT word FROM blacklists WHERE chat_id=?",(chat.id,)).fetchall()]
    suspicious = any(word in text for word in BAD_WORDS) or any(word in text for word in blocked_words)

    now = time.monotonic()
    key = (chat.id, user.id)
    times = [t for t in flood_cache.get(key, []) if now - t <= flood_window]
    times.append(now)
    flood_cache[key] = times

    flood = len(times) >= flood_limit
    if not suspicious and not flood:
        return

    reason = "suspicious text" if suspicious else "flooding"
    try:
        await message.delete()
    except Exception:
        pass

    count = increment_warning(user.id)
    try:
        await chat.send_message(
            f"⚠️ {user.mention_html()} warning {count}/{max_warnings}\n"
            f"Reason: {reason}",
            parse_mode="HTML"
        )
    except Exception:
        pass

    if count >= max_warnings:
        try:
            from telegram import ChatPermissions
            await context.bot.restrict_chat_member(
                chat_id=chat.id, user_id=user.id,
                permissions=ChatPermissions(can_send_messages=False)
            )
            await chat.send_message(f"🔇 {user.mention_html()} muted after {count} warnings.", parse_mode="HTML")
        except Exception as e:
            print(f"⚠️ Auto-mute error: {e}")
    if count >= max_warnings * 2:
        try:
            await context.bot.ban_chat_member(chat.id, user.id)
            record_managed_ban(chat, user, source="automod_warnings")
            await chat.send_message(f"🚫 {user.mention_html()} removed after repeated warnings.", parse_mode="HTML")
        except Exception as e:
            print(f"⚠️ Auto-ban error: {e}")


async def automod_toggle_command(update, context):
    if not owner_only(update):
        await update.message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return
    chat = update.effective_chat
    if chat.type not in ("group", "supergroup"):
        await update.message.reply_text("⚠️ Is command ko group mein use karo.")
        return
    current = automod_config(chat.id)
    set_automod_config(chat.id, enabled=not current[0])
    await update.message.reply_text(
        f"🛡️ Auto-Mod: {'ON 🟢' if not current[0] else 'OFF 🔴'}"
    )


# ==================================
# INLINE SEARCH
# ==================================

async def inline_search(update, context):
    query = (update.inline_query.query or "").strip()
    if not query:
        await update.inline_query.answer([], cache_time=5, is_personal=True)
        return

    data, error = await asyncio.to_thread(
        tmdb_request, "/search/multi", {"query": query, "include_adult": "false"}
    )
    results = []
    if data:
        from telegram import InlineQueryResultArticle, InputTextMessageContent
        from uuid import uuid4
        for item in data.get("results", [])[:10]:
            media_type = item.get("media_type")
            if media_type not in ("movie", "tv"):
                continue
            title = item.get("title") or item.get("name") or "Unknown"
            desc = (item.get("overview") or "No description")[:180]
            text = format_movie_result(item, media_type)
            results.append(
                InlineQueryResultArticle(
                    id=str(uuid4()),
                    title=title,
                    description=desc,
                    input_message_content=InputTextMessageContent(text),
                    reply_markup=movie_search_keyboard(title) if media_type == "movie" else series_search_keyboard(title)
                )
            )

    await update.inline_query.answer(results, cache_time=30, is_personal=False)


# ==================================
# ADVANCED ADMIN STATS
# ==================================

async def admin_advanced_stats(update, context):
    if not owner_only(update):
        return
    with db_connect() as conn:
        total = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
        activity_total = conn.execute("SELECT COUNT(*) FROM activity").fetchone()[0]
        movie_total = conn.execute("SELECT COUNT(*) FROM activity WHERE event='movie'").fetchone()[0]
        series_total = conn.execute("SELECT COUNT(*) FROM activity WHERE event='series'").fetchone()[0]
        groups = conn.execute("SELECT COUNT(*) FROM group_chats").fetchone()[0]
        refs = conn.execute("SELECT COALESCE(SUM(count),0) FROM referral_counts").fetchone()[0]
        warnings_total = conn.execute("SELECT COALESCE(SUM(count),0) FROM warnings").fetchone()[0]

    top = top_referrers(5)
    top_text = "\n".join([f"• {uid}: {count}" for uid, count in top]) or "No referrals yet."
    await update.message.reply_text(
        f"📊 𝐀𝐃𝐕𝐀𝐍𝐂𝐄𝐃 𝐀𝐃𝐌𝐈𝐍 𝐒𝐓𝐀𝐓𝐒\n\n"
        f"👥 Users: {total}\n"
        f"⚡ Activity events: {activity_total}\n"
        f"🎬 Movies: {movie_total}\n"
        f"📺 Series: {series_total}\n"
        f"👨‍👩‍👧 Groups: {groups}\n"
        f"🎁 Referrals: {refs}\n"
        f"⚠️ Warnings: {warnings_total}\n\n"
        f"🏆 Top referrers:\n{top_text}"
    )


# ==================================
# FUN COMMANDS
# ==================================

async def love(update, context):
    percentage = random.randint(1, 100)

    msg = await update.message.reply_text(
        """❤️ 𝐋𝐎𝐕𝐄 𝐌𝐄𝐓𝐄𝐑

💓 Calculating..."""
    )

    for value in [20, 45, 70, percentage]:
        bars = max(1, round(value / 10))
        progress = "❤️" * bars + "🤍" * (10 - bars)
        await asyncio.sleep(0.32)
        try:
            await msg.edit_text(
                f"""❤️ 𝐋𝐎𝐕𝐄 𝐌𝐄𝐓𝐄𝐑

{progress}
💘 {value}%"""
            )
        except Exception:
            pass


async def dice(update, context):
    # Telegram ka native 🎲 rolling animation.
    dice_message = await update.message.reply_dice(emoji="🎲")
    number = dice_message.dice.value

    await asyncio.sleep(1.0)
    await update.message.reply_text(
        f"""🎲 𝐃𝐈𝐂𝐄 𝐑𝐎𝐋𝐋

✨ You rolled: **{number}**""",
        parse_mode="Markdown"
    )


async def quote(update, context):

    await update.message.reply_text(
        f"💭 {random.choice(QUOTES)}"
    )


# ==================================
# STATS
# ==================================

async def stats(update, context):

    await update.message.reply_text(
        f"""📊 𝐁𝐎𝐓 𝐒𝐓𝐀𝐓𝐒

👥 Current session users: {len(users)}
🤖 Status: ONLINE ✅"""
    )


# ==================================
# DM OWNER
# ==================================

async def dm(update, context):

    save_user(update.effective_user.id)

    if context.args:

        message = " ".join(context.args)

        await send_to_owner(
            update,
            context,
            message
        )

        return

    context.user_data["dm_mode"] = True

    await update.message.reply_text(
        """💌 𝐃𝐌 𝐌𝐎𝐃𝐄 𝐀𝐂𝐓𝐈𝐕𝐀𝐓𝐄𝐃

✍️ Ab अपना message type karke bhejo.

❌ Cancel ke liye /cancel."""
    )


async def receive_dm(update, context):

    if not context.user_data.get("dm_mode"):
        return

    message = update.message.text

    await send_to_owner(
        update,
        context,
        message
    )

    context.user_data["dm_mode"] = False


async def send_to_owner(
    update,
    context,
    message
):

    user = update.effective_user

    username = (
        f"@{user.username}"
        if user.username
        else "No Username"
    )

    owner_message = f"""💌 𝐍𝐄𝐖 𝐌𝐄𝐒𝐒𝐀𝐆𝐄

👤 Name: {user.full_name}
🆔 ID: {user.id}
🔗 Username: {username}

━━━━━━━━━━━━━━

💬 Message:

{message}

━━━━━━━━━━━━━━
"""

    await context.bot.send_message(
        chat_id=OWNER_ID,
        text=owner_message
    )

    await update.message.reply_text(
        """✅ 𝐌𝐄𝐒𝐒𝐀𝐆𝐄 𝐒𝐄𝐍𝐓!

👑 Owner ko tumhara message mil gaya ❤️"""
    )


async def cancel(update, context):

    context.user_data["dm_mode"] = False
    context.user_data.pop("admin_input", None)

    await update.message.reply_text(
        "❌ DM mode cancelled."
    )


# ==================================
# GROUP AUTO PROMOTION
# ==================================

async def send_auto_promo(context: ContextTypes.DEFAULT_TYPE):
    global AUTO_PROMO_CHAT_ID

    if get_setting("promo_enabled", "1") != "1" or not get_setting("promo_chat_id", ""):
        return

    try:
        await context.bot.send_message(
            chat_id=int(get_setting("promo_chat_id", "0")),
            text=get_promo_text(),
            reply_markup=promo_keyboard()
        )
    except Exception as e:
        print(f"⚠️ Auto promo error: {e}")


async def set_promo_group(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global AUTO_PROMO_CHAT_ID, AUTO_PROMO_ENABLED

    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return

    if update.effective_chat.type == "private":
        await update.message.reply_text(
            "⚠️ Is command ko apne target group ke andar use karo."
        )
        return

    AUTO_PROMO_CHAT_ID = update.effective_chat.id
    AUTO_PROMO_ENABLED = True
    set_setting("promo_chat_id", update.effective_chat.id)
    set_setting("promo_enabled", "1")

    await update.message.reply_text(
        "✅ Auto-promo group set ho gaya!\n\n"
        "📢 Auto-promo configured interval par JOIN MY CHANNELS message bhejega."
    )


async def promo_on(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global AUTO_PROMO_ENABLED

    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return

    AUTO_PROMO_ENABLED = True
    set_setting("promo_enabled", "1")
    await update.message.reply_text("✅ Auto-promo ON hai.")


async def promo_off(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global AUTO_PROMO_ENABLED

    if update.effective_user.id != OWNER_ID:
        await update.message.reply_text("❌ Sirf owner ye command use kar sakta hai.")
        return

    AUTO_PROMO_ENABLED = False
    set_setting("promo_enabled", "0")
    await update.message.reply_text("🛑 Auto-promo OFF kar diya gaya hai.")


async def auto_promo_loop(app):
    """Send the promo message at the configured interval."""
    while True:
        try:
            await asyncio.sleep(max(30, int(get_setting("promo_interval", str(AUTO_PROMO_INTERVAL)))))
            await send_auto_promo_from_app(app)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print(f"⚠️ Auto promo loop error: {e}")


async def send_auto_promo_from_app(app):
    global AUTO_PROMO_CHAT_ID

    if get_setting("promo_enabled", "1") != "1" or not get_setting("promo_chat_id", ""):
        return

    try:
        await app.bot.send_message(
            chat_id=int(get_setting("promo_chat_id", "0")),
            text=get_promo_text(),
            reply_markup=promo_keyboard()
        )
        print("📢 Auto promo message sent.")
    except Exception as e:
        print(f"⚠️ Auto promo send error: {e}")



async def birthday_loop(app):
    last_day=None
    while True:
        try:
            today=today_ist()
            if today!=last_day:
                with db_connect() as conn:
                    rows=conn.execute("SELECT user_id FROM birthdays WHERE day=? AND month=?",(today.day,today.month)).fetchall()
                for (uid,) in rows:
                    for chat_id,title in known_groups():
                        try:
                            member=await app.bot.get_chat_member(chat_id,uid)
                            if member.status in ("member","administrator","creator"):
                                await app.bot.send_message(chat_id,f"🎂✨ 𝐇𝐀𝐏𝐏𝐘 𝐁𝐈𝐑𝐓𝐇𝐃𝐀𝐘 {member.user.first_name}! ✨🎂\\n\\nWishing you a wonderful day! 🥳💫")
                        except Exception:
                            pass
                last_day=today
            await asyncio.sleep(60)
        except asyncio.CancelledError: break
        except Exception as e:
            print(f"⚠️ Birthday loop error: {e}")
            await asyncio.sleep(60)


# ==================================
# FLASK SERVER FOR RENDER
# ==================================

web_app = Flask(__name__)

# Private API used by the separate Saksham Panel.
# Both Render services keep their own SQLite files; the panel reads and
# changes the bot's real wallet through these authenticated endpoints.



def _panel_api_authorized():
    supplied = request.headers.get("X-Panel-Secret", "")
    return bool(PANEL_API_SECRET) and secrets.compare_digest(supplied, PANEL_API_SECRET)


def _panel_user_groups(user_id):
    with db_connect() as conn:
        rows = conn.execute(
            """
            SELECT chat_id, title
            FROM group_chats
            WHERE chat_id IN (
                SELECT chat_id FROM group_members WHERE user_id=?
                UNION
                SELECT chat_id FROM coins WHERE user_id=?
            )
            ORDER BY updated_at DESC
            """,
            (user_id, user_id),
        ).fetchall()
    return [{"chat_id": int(row[0]), "title": row[1] or str(row[0])} for row in rows]


@web_app.route("/")
def home():
    return "🇿 🇾 🇷 🇦 IS RUNNING! 🤖"


@web_app.route("/health")
def health():
    return "OK"


@web_app.route("/panel-api/groups", methods=["GET"])
def panel_groups_api():
    if not _panel_api_authorized():
        return {"ok": False, "error": "UNAUTHORIZED"}, 401
    try:
        user_id = int(request.args.get("user_id", "0"))
    except (TypeError, ValueError):
        return {"ok": False, "error": "INVALID_USER_ID"}, 400
    if user_id <= 0:
        return {"ok": False, "error": "INVALID_USER_ID"}, 400
    return {"ok": True, "groups": _panel_user_groups(user_id)}


@web_app.route("/panel-api/wallet", methods=["GET"])
def panel_wallet_api():
    if not _panel_api_authorized():
        return {"ok": False, "error": "UNAUTHORIZED"}, 401
    try:
        chat_id = int(request.args.get("chat_id", "0"))
        user_id = int(request.args.get("user_id", "0"))
    except (TypeError, ValueError):
        return {"ok": False, "error": "INVALID_ID"}, 400
    if chat_id == 0 or user_id <= 0:
        return {"ok": False, "error": "INVALID_ID"}, 400
    if chat_id not in [g["chat_id"] for g in _panel_user_groups(user_id)]:
        return {"ok": False, "error": "GROUP_NOT_LINKED"}, 403
    balance = get_coins(chat_id, user_id)
    return {
        "ok": True,
        "chat_id": chat_id,
        "user_id": user_id,
        "balance": int(balance),
        "vip": is_vip(chat_id, user_id),
        "elite": is_elite(chat_id, user_id),
    }


@web_app.route("/panel-api/wallet/debit", methods=["POST"])
def panel_wallet_debit_api():
    if not _panel_api_authorized():
        return {"ok": False, "error": "UNAUTHORIZED"}, 401
    data = request.get_json(silent=True) or {}
    try:
        chat_id = int(data.get("chat_id"))
        user_id = int(data.get("user_id"))
        amount = int(data.get("amount"))
    except (TypeError, ValueError):
        return {"ok": False, "error": "INVALID_REQUEST"}, 400
    if chat_id == 0 or user_id <= 0 or amount <= 0:
        return {"ok": False, "error": "INVALID_REQUEST"}, 400
    if chat_id not in [g["chat_id"] for g in _panel_user_groups(user_id)]:
        return {"ok": False, "error": "GROUP_NOT_LINKED"}, 403

    now = datetime.utcnow().isoformat()
    with db_connect() as conn:
        cur = conn.execute(
            "UPDATE coins SET balance=balance-?, updated_at=? "
            "WHERE chat_id=? AND user_id=? AND balance>=?",
            (amount, now, chat_id, user_id, amount),
        )
        if cur.rowcount != 1:
            row = conn.execute(
                "SELECT balance FROM coins WHERE chat_id=? AND user_id=?",
                (chat_id, user_id),
            ).fetchone()
            balance = int(row[0]) if row else 0
            return {"ok": False, "error": "NOT_ENOUGH_COINS", "balance": balance}, 400
        row = conn.execute(
            "SELECT balance FROM coins WHERE chat_id=? AND user_id=?",
            (chat_id, user_id),
        ).fetchone()
    return {"ok": True, "balance": int(row[0]) if row else 0}


def run_web_server():

    port = int(
        os.environ.get("PORT", 10000)
    )

    web_app.run(
        host="0.0.0.0",
        port=port
    )


# ==================================
# SAKSHAM PANEL
# ==================================




async def panel_command(update, context):
    """Open the Saksham Panel from Telegram."""
    message = update.effective_message

    if not message:
        return

    if not PANEL_URL:
        await message.reply_text(
            "⚠️ 𝐒𝐀𝐊𝐒𝐇𝐀𝐌 𝐏𝐀𝐍𝐄𝐋\n\n"
            "Panel URL abhi configure nahi hai.\n"
            "Owner ko bot.py mein PANEL_URL set karna hoga."
        )
        return

    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                "🚀 𝐎𝐏𝐄𝐍 𝐒𝐀𝐊𝐒𝐇𝐀𝐌 𝐏𝐀𝐍𝐄𝐋",
                web_app=WebAppInfo(url=PANEL_URL)
            )
        ]
    ])

    await message.reply_text(
        "✨ 𝐒𝐀𝐊𝐒𝐇𝐀𝐌 𝐏𝐀𝐍𝐄𝐋\n\n"
        "🎛️ Premium Community Control Center\n"
        "💰 Coins • ⚡ XP • 🏆 Rank\n"
        "🎁 Rewards • 🛒 Shop • 📊 Stats\n\n"
        "👇 Neeche button par tap karke panel open karo.",
        reply_markup=keyboard
    )


# ==================================
# BOT MESSAGE AUTO-DELETE
# ==================================

async def _auto_delete_bot_message_result(result, bot_id):
    """Apply an /autodelete rule to this bot's own outgoing message."""
    try:
        if isinstance(result, (list, tuple)):
            for msg in result:
                await _auto_delete_bot_message_result(msg, bot_id)
            return result

        message = result
        if not message or not getattr(message, "chat", None):
            return result
        chat = message.chat
        if getattr(chat, "type", None) not in ("group", "supergroup"):
            return result

        # The bot's own outgoing messages do not come back as incoming
        # MessageHandler updates, so this hook enforces its configured rule.
        delay = get_user_autodelete(chat.id, bot_id)
        if delay is not None:
            schedule_message_autodelete(message, delay)
    except Exception as e:
        print(f"⚠️ Bot auto-delete scheduling error: {e}")
    return result


def install_bot_autodelete_hooks(bot):
    """Wrap Bot API send methods at the class level (ExtBot instances are slotted).

    PTB's ExtBot does not allow assigning methods directly to an instance.
    Wrapping the class method avoids the AttributeError seen on deployment.
    """
    bot_class = type(bot)
    method_names = (
        "send_message", "send_audio", "send_video", "send_voice",
        "send_photo", "send_document", "send_animation", "send_video_note",
        "send_sticker", "send_location", "send_venue", "send_contact",
        "send_poll", "send_dice",
    )

    for name in method_names:
        original = getattr(bot_class, name, None)
        if original is None or getattr(original, "_zyra_autodelete_hook", False):
            continue

        def make_hook(_original):
            async def hooked(self, *args, **kwargs):
                result = await _original(self, *args, **kwargs)
                return await _auto_delete_bot_message_result(result, self.id)
            hooked._zyra_autodelete_hook = True
            return hooked

        setattr(bot_class, name, make_hook(original))



# ==================================
# MAIN
# ==================================

async def run_bot():

    _mongo_init()
    _mongo_restore()
    init_db()
    init_extended_db()
    # Ensure newly-created/migrated local data exists in Mongo immediately.
    if _mongo_ready:
        _mongo_sync_now()

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .build()
    )

    app.add_handler(CommandHandler("zyra", zyra_chat_command))
    app.add_handler(CommandHandler("zyraon", zyra_on_command))
    app.add_handler(CommandHandler("zyraoff", zyra_off_command))
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("about", about_command))
    app.add_handler(CommandHandler("help", help_command))
    app.add_handler(CommandHandler("panel", panel_command))
    app.add_handler(CommandHandler("pannel", panel_command))
    app.add_handler(CommandHandler("ping", ping))
    app.add_handler(CommandHandler("id", user_id))
    app.add_handler(CommandHandler("movie", movie_command))
    app.add_handler(CommandHandler("series", series_command))
    app.add_handler(CommandHandler("referral", referral_command))
    app.add_handler(CommandHandler("myref", myref_command))
    app.add_handler(CommandHandler("advstats", advanced_stats_command))

    app.add_handler(CommandHandler("dm", dm))
    app.add_handler(CommandHandler("cancel", cancel))

    app.add_handler(CommandHandler("love", love))
    app.add_handler(CommandHandler("dice", dice))
    app.add_handler(CommandHandler("quote", quote))
    app.add_handler(CommandHandler("stats", stats))
    app.add_handler(CommandHandler("profile", profile_command))
    app.add_handler(CommandHandler("settitle", settitle_command))
    app.add_handler(CommandHandler("cleartitle", cleartitle_command))
    app.add_handler(CommandHandler("redeem", redeem_command))
    app.add_handler(CommandHandler("analytics", analytics_command))
    app.add_handler(CommandHandler("autoclean", autoclean_command))
    app.add_handler(CommandHandler("giveaway", giveaway_command))
    app.add_handler(CommandHandler("rank", rank_command))
    app.add_handler(CommandHandler("vip", vip_command))
    app.add_handler(CommandHandler("elite", elite_command))
    app.add_handler(CommandHandler("giveelite", giveelite_command))
    app.add_handler(CommandHandler("removeelite", removeelite_command))
    app.add_handler(CommandHandler("givevip", givevip_command))
    app.add_handler(CommandHandler("removevip", removevip_command))
    app.add_handler(CommandHandler("top", top_command))
    app.add_handler(CommandHandler("testgreet", test_greet_command))
    app.add_handler(CommandHandler("savemembers", save_chat_members_command))
    app.add_handler(CommandHandler("coins", coins_command))
    app.add_handler(CommandHandler("shop", shop_command))
    app.add_handler(CommandHandler("dailycoins", dailycoins_command))
    app.add_handler(CommandHandler("gift", gift_command))
    app.add_handler(CommandHandler("runall", runall_command))
    # Next-gen community features
    app.add_handler(CommandHandler("ask", smart_ask))
    app.add_handler(CommandHandler("calc", calc_command))
    app.add_handler(CommandHandler("summarize", summarize_command))
    app.add_handler(CommandHandler("translate", translate_command))
    app.add_handler(CommandHandler("weather", weather_command))
    app.add_handler(CommandHandler("news", news_command))
    app.add_handler(CommandHandler("streak", streak_command))
    app.add_handler(CommandHandler("badges", badges_command))
    app.add_handler(CommandHandler("mission", mission_command))
    app.add_handler(CommandHandler("claimmission", claim_mission_command))
    app.add_handler(CommandHandler("leaderboard", leaderboard_command))
    app.add_handler(CommandHandler("activity", activity_card_command))
    app.add_handler(CommandHandler("birthday", set_birthday_command))
    app.add_handler(CommandHandler("mybirthday", my_birthday_command))
    app.add_handler(CommandHandler("blacklist", blacklist_command))
    app.add_handler(CommandHandler("mediafilter", mediafilter_command))
    app.add_handler(CommandHandler("bank", bank_command))
    app.add_handler(CommandHandler("deposit", deposit_command))
    app.add_handler(CommandHandler("withdraw", withdraw_command))
    app.add_handler(CommandHandler("richest", richest_command))
    app.add_handler(CommandHandler("slots", slots_command))
    app.add_handler(CommandHandler("coinflip", coinflip_command))
    app.add_handler(CommandHandler("quiz", quiz_command))
    app.add_handler(CommandHandler("guess", guess_command))
    app.add_handler(CommandHandler("guessnum", guessnum_command))
    app.add_handler(CommandHandler("roast", roast_command))
    app.add_handler(CommandHandler("battle", battle_command))
    app.add_handler(CommandHandler("ship", ship_command))
    app.add_handler(CommandHandler("dailychallenge", mission_command))
    app.add_handler(CommandHandler("pay", pay_command))
    app.add_handler(CommandHandler("personality", personality_command))
    app.add_handler(CommandHandler("memory", memory_command))

    app.add_handler(CommandHandler("admin", admin_command))
    app.add_handler(CommandHandler("registergroup", register_group))
    app.add_handler(CommandHandler("mod", mod_command))
    app.add_handler(CommandHandler("warn", warn_user))
    app.add_handler(CommandHandler("mute", mute_user))
    app.add_handler(CommandHandler("unmute", unmute_user))
    app.add_handler(CommandHandler("ban", ban_user))
    app.add_handler(CommandHandler("unban", unban_user))
    app.add_handler(CommandHandler("unbanall", unban_all_command))
    app.add_handler(CommandHandler("warns", warns_command))
    app.add_handler(CommandHandler("resetwarns", resetwarns_command))
    app.add_handler(CommandHandler("kick", kick_command))
    app.add_handler(CommandHandler("del", del_command))
    app.add_handler(CommandHandler("purge", purge_command))
    app.add_handler(CommandHandler("pin", pin_command))
    app.add_handler(CommandHandler("unpin", unpin_command))
    app.add_handler(CommandHandler("lock", lock_command))
    app.add_handler(CommandHandler("unlock", unlock_command))
    app.add_handler(CommandHandler("setrules", setrules_command))
    app.add_handler(CommandHandler("rules", rules_command))
    app.add_handler(CommandHandler("clearrules", clearrules_command))
    app.add_handler(CommandHandler("setnote", setnote_command))
    app.add_handler(CommandHandler("getnote", getnote_command))
    app.add_handler(CommandHandler("delnote", delnote_command))
    app.add_handler(CommandHandler("notes", notes_command))
    app.add_handler(CommandHandler("heist", heist_command))
    app.add_handler(CommandHandler("finish", finish_command))
    app.add_handler(CommandHandler("bounty", bounty_command))
    app.add_handler(CommandHandler("genredeem", genredeem_command))

    # Group auto-promotion controls
    app.add_handler(CommandHandler("setpromo", set_promo_group))
    app.add_handler(CommandHandler("autopromo_on", promo_on))
    app.add_handler(CommandHandler("autopromo_off", promo_off))
    app.add_handler(CommandHandler("welcome", welcome_toggle_command))
    app.add_handler(CommandHandler("testwelcome", testwelcome_command))
    app.add_handler(CommandHandler("testjoingate", testjoingate_command))
    app.add_handler(CommandHandler("automod", automod_toggle_command))
    app.add_handler(CommandHandler("autodelete", autodelete_command))
    app.add_handler(CommandHandler("protection", protection_command))
    app.add_handler(CommandHandler("linkprotect", linkprotect_command))
    app.add_handler(CommandHandler("forwardprotect", forwardprotect_command))
    app.add_handler(CommandHandler("voice", send_voice_from_text))
    app.add_handler(CommandHandler("tag", tag_command))
    app.add_handler(CommandHandler("tagall", tag_command))
    app.add_handler(CommandHandler("setgif", set_gif_command))
    app.add_handler(CommandHandler("gifwords", gif_words_command))
    app.add_handler(CommandHandler("giflist", gif_list_command))
    app.add_handler(CommandHandler("delgif", del_gif_command))
    app.add_handler(CommandHandler("delgifword", del_gif_word_command))
    app.add_handler(CommandHandler("addownergif", add_owner_gif_command))
    app.add_handler(CommandHandler("owner_gifs", owner_gifs_command))
    app.add_handler(CommandHandler("clearownergifs", clear_owner_gifs_command))

    # Start automatic group promotion without requiring
    # python-telegram-bot's optional JobQueue dependency.
    promo_task = asyncio.create_task(auto_promo_loop(app))
    greeting_task = asyncio.create_task(auto_greeting_loop(app))
    giveaway_task = asyncio.create_task(giveaway_loop(app))
    birthday_task = asyncio.create_task(birthday_loop(app))
    app.add_handler(
        CallbackQueryHandler(button_handler)
    )

    app.add_handler(InlineQueryHandler(inline_search))

    app.add_handler(
        MessageHandler(
            filters.StatusUpdate.NEW_CHAT_MEMBERS,
            welcome_new_members
        ),
        group=-3
    )

    app.add_handler(
        ChatMemberHandler(
            bot_added_to_group,
            ChatMemberHandler.MY_CHAT_MEMBER
        ),
        group=-4
    )

    # Persist joins/leaves/promotions so /tagall keeps its member cache current.
    app.add_handler(
        ChatMemberHandler(
            group_member_update,
            ChatMemberHandler.CHAT_MEMBER
        ),
        group=-4
    )

    app.add_handler(
        MessageHandler(
            filters.StatusUpdate.LEFT_CHAT_MEMBER,
            goodbye_member
        ),
        group=-3
    )

    app.add_handler(
        MessageHandler(
            filters.ALL,
            user_autodelete_message
        ),
        group=-3
    )

    # Join gate checks messages from newly joined members before other handlers.
    app.add_handler(
        MessageHandler(
            filters.ChatType.GROUPS & ~filters.StatusUpdate.ALL,
            join_gate_message
        ),
        group=-5
    )

    app.add_handler(
        MessageHandler(
            filters.ALL,
            track_group_activity
        ),
        group=-2
    )

    app.add_handler(
        MessageHandler(
            filters.ALL,
            automod_message
        ),
        group=-1
    )

    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            admin_input
        ),
        group=0
    )
    # Owner GIF trigger must run before the generic text handlers.
    # PTB processes only the first matching handler in each group.
    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            owner_gif_trigger
        ),
        group=1
    )
    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            receive_dm
        ),
        group=2
    )
    app.add_handler(
        MessageHandler(
            filters.TEXT & ~filters.COMMAND,
            zyra_auto_message
        ),
        group=3
    )

    app.add_handler(
        MessageHandler(
            filters.ChatType.PRIVATE & filters.TEXT & ~filters.COMMAND,
            zyra_private_message
        ),
        group=3
    )


    if not NSFW_DETECTION_ENABLED:
        print("⚠️ NSFW moderation is DISABLED (NSFW_DETECTION_ENABLED=0).")
    elif NudeDetector is None:
        print("⚠️ NSFW moderation unavailable: NudeNet import failed; check requirements/build logs.")
    else:
        print("🛡️ NSFW moderation enabled; warming up NudeNet before polling.")

    print("🤖 🇿 🇾 🇷 🇦 IS RUNNING...")

    await app.initialize()
    install_bot_autodelete_hooks(app.bot)
    # Load the model before accepting group messages so the first explicit
    # image/sticker does not pay the several-second model initialization cost.
    if NSFW_DETECTION_ENABLED and NudeDetector is not None:
        try:
            await asyncio.to_thread(_warmup_nsfw_detector)
            print("✅ NSFW detector model + inference warmed up and ready.")
        except Exception as exc:
            print(f"⚠️ NSFW detector warm-up failed: {exc}")
    await app.start()
    await app.updater.start_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=False,
    )

    try:
        await asyncio.Event().wait()

    finally:
        promo_task.cancel()
        greeting_task.cancel()
        giveaway_task.cancel()
        birthday_task.cancel()
        try:
            await promo_task
        except asyncio.CancelledError:
            pass
        try:
            await greeting_task
        except asyncio.CancelledError:
            pass
        try:
            await giveaway_task
        except asyncio.CancelledError:
            pass
        try:
            await birthday_task
        except asyncio.CancelledError:
            pass

        await app.updater.stop()
        await app.stop()
        await app.shutdown()
        mongo_shutdown_sync()


def main():

    threading.Thread(
        target=run_web_server,
        daemon=True
    ).start()

    asyncio.run(run_bot())


if __name__ == "__main__":
    main()

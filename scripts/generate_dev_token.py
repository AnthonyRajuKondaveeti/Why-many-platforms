"""Generate a long-lived dev JWT for local demo use.

Usage:
    python scripts/generate_dev_token.py

Paste the printed token into your browser console:
    localStorage.setItem('demo_token', '<token>')

Then reload the app.
"""

import os
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

# Load .env so JWT_PRIVATE_KEY is available
try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).parent.parent / ".env")
except ImportError:
    sys.exit("Missing python-dotenv. Run: pip install python-dotenv")

try:
    import jwt
except ImportError:
    sys.exit("Missing PyJWT. Run: pip install PyJWT cryptography")

private_key_pem = os.environ.get("JWT_PRIVATE_KEY", "").strip()
if not private_key_pem:
    sys.exit("JWT_PRIVATE_KEY not found in .env")

# Use a stable demo org ID so data persists across token regenerations.
# On first run a random ID is chosen and saved to .env as DEMO_ORG_ID.
# Subsequent runs reuse that ID so all Telegram/Instagram data stays visible.
_env_path = Path(__file__).parent.parent / ".env"

demo_org_id = os.environ.get("DEMO_ORG_ID", "").strip()
if not demo_org_id:
    demo_org_id = str(uuid.uuid4())
    with open(_env_path, "a") as _f:
        _f.write(f"\nDEMO_ORG_ID={demo_org_id}\n")
    print(f"[setup] Generated stable demo org — saved DEMO_ORG_ID={demo_org_id} to .env")

demo_user_id = str(uuid.uuid4())

payload = {
    "org_id": demo_org_id,
    "user_id": demo_user_id,
    "role": "owner",
    "exp": datetime.now(UTC) + timedelta(days=365),
    "iat": datetime.now(UTC),
}

token = jwt.encode(payload, private_key_pem, algorithm="RS256")

print("\n=== DEMO JWT TOKEN (valid 365 days) ===\n")
print(token)
print("\n=== Paste this into your browser console ===\n")
print(f"localStorage.setItem('demo_token', '{token}')")
print(f"\norg_id  : {demo_org_id}")
print(f"user_id : {demo_user_id}")
print(f"role    : owner")

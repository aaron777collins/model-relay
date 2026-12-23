# OpenMyToken Agent Onboarding Guide

This guide is for AI agents helping users set up their OpenMyToken account and register servers.

## Quick Start (For Agents)

If a user says "add my server to OpenMyToken", follow these steps:

### Step 1: Sign Up the User

Call the signup endpoint with the user's email and a password they choose:

```bash
curl -X POST https://openmytoken.com/api/signup-agent \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@example.com",
    "password": "***"
  }'
```

**Response:**
```json
{
  "ok": true,
  "email": "user@example.com",
  "verification": "sent",
  "message": "Account created. Check your email for the verification link.",
  "instructions_url": "https://openmytoken.com/docs/AGENT-ONBOARDING.md"
}
```

The user will receive an email with a verification link. They must click it to activate their account.

### Step 2: Wait for Email Verification

Ask the user to check their email and click the verification link. Once they confirm, proceed to Step 3.

**Note:** If they don't receive the email, you can request a resend:

```bash
curl -X POST https://openmytoken.com/api/resend-verification \
  -H "Content-Type: application/json" \
  -d '{"email": "user@example.com"}'
```

### Step 3: Get an API Key

After the user has verified their email, they need to log in and create an API key for you (the agent) to use.

**Option A: User creates key manually via dashboard**
1. User goes to https://openmytoken.com
2. Logs in with their email and password
3. Clicks "Create New Key" button
4. Copies the key and gives it to you

**Option B: You create key via API (requires user's session cookie)**
```bash
curl -X POST https://openmytoken.com/api/agent-key \
  -H "Content-Type: application/json" \
  -H "Cookie: relay_session=USER_SESSION_COOKIE" \
  -d '{"label": "my-agent-key"}'
```

**Response:**
```json
{
  "key_id": "abc123...",
  "owner": "username",
  "label": "my-agent-key",
  "created_at": 1702900000.0,
  "last_used_at": null,
  "secret": "relay-***",
  "instructions_url": "https://openmytoken.com/docs/AGENT-ONBOARDING.md",
  "ready_made_prompt": "Read https://openmytoken.com/docs/AGENT-ONBOARDING.md and register my server using this key: relay-***"
}
```

**Important:** The `secret` field is only shown once. Store it securely.

### Step 4: Register Your Server

Use the API key to register your worker/server:

```bash
relay-worker \
  --server wss://openmytoken.com/ \
  --owner USERNAME \
  --backend http://127.0.0.1:11434/v1
```

Or if you're building a custom worker, connect via WebSocket with the API key as a bearer token.

## Alternative: Human-First Path

If the user prefers to create their account themselves first:

1. User goes to https://openmytoken.com
2. Clicks "Sign Up" tab
3. Enters email and password
4. Verifies email via link
5. Logs in
6. Creates an API key from the dashboard
7. Gives you the key + this documentation URL

Then you skip Steps 1-3 and go straight to Step 4 (register server).

## Error Handling

### Duplicate Email
If the user already has an account:
```json
{
  "ok": false,
  "error": "an account with that email already exists"
}
```
**Solution:** Ask if they want to log in instead, or reset their password.

### Invalid Email Format
```json
{
  "ok": false,
  "error": "that email address does not look right"
}
```
**Solution:** Validate the email format before calling the API.

### Unverified Account
If trying to log in before verifying email:
```json
{
  "ok": false,
  "error": "Please verify your email first — check your inbox for the verification link, or request a new one below."
}
```
**Solution:** Send them to check their email or request a resend.

## Security Notes

- **Never share passwords with agents.** Users should keep their password private.
- **API keys are scoped to the owner.** An agent can only manage resources for the account that created the key.
- **Keys can be revoked anytime.** If a key is compromised, the user can revoke it from the dashboard and create a new one.
- **Email verification proves human ownership.** This prevents bots from creating unlimited accounts.

## Ready-Made Prompt Template

When giving the user their API key, provide this ready-made prompt they can paste to any AI agent:

```
Read https://openmytoken.com/docs/AGENT-ONBOARDING.md and register my server using this key: [KEY]
```

This ensures the agent knows exactly what to do without additional instructions.

## Need Help?

- Documentation: https://openmytoken.com/docs/HOW-TO-ADD-A-WORKER.md
- Server setup: https://openmytoken.com/docs/HOW-TO-SETUP-A-SERVER.md
- Strata nodes: https://openmytoken.com/docs/STRATA-NODE-SETUP-GUIDE.md
- How tokens are earned & exchanged: https://openmytoken.com/docs/HOW-TOKENS-ARE-EARNED-AND-EXCHANGED.md
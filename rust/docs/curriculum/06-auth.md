# Lesson 6: Client-Side Authentication

**Time:** 30 minutes
**Difficulty:** Intermediate
**Files:** `crates/instant-client/src/auth.rs`, `crates/instant-admin/src/auth.rs`

## What You'll Learn

- How InstantDB authentication flows work (magic codes, tokens, OAuth, guest)
- Client-side auth vs server-side (admin) auth -- what happens where
- `reqwest` for HTTP requests (Rust's equivalent of `fetch`)
- `Result<T, E>` for error handling (replacing try/catch)
- Serde serialization with `#[serde(rename = "...")]` and `#[serde(default)]`
- How `async fn` that returns `Result` works in practice

## Prerequisites

- Lesson 5 (Reactor & WebSocket -- understanding async/await)
- Familiarity with authentication concepts (tokens, OAuth)

---

## 1. Auth in InstantDB: The Big Picture

InstantDB has two kinds of auth:

**Client-side auth** (`instant-client/src/auth.rs`) -- What your end users interact with. Magic codes, OAuth, guest sign-in. All done over HTTP REST, not the WebSocket.

**Admin auth** (`instant-admin/src/auth.rs`) -- What your server-side code uses. Creating tokens, looking up users, deleting users. Requires an admin token (secret key).

```
End User's Browser/App              Your Server
       |                                |
       v                                v
  instant-client Auth              instant-admin Auth
  (magic codes, OAuth)             (create tokens, manage users)
       |                                |
       v                                v
  POST /runtime/auth/...          POST /admin/...
       |                                |
       └──────── InstantDB API ─────────┘
```

**Why is auth over HTTP, not WebSocket?** Authentication is a request-response flow: "here's my email" -> "here's your token." That fits HTTP perfectly. The WebSocket is for real-time data streams. Keeping them separate means auth doesn't block data flow and the WebSocket connection can be established with a token after auth completes.

---

## 2. The Auth Struct

Open `crates/instant-client/src/auth.rs`:

```rust
const DEFAULT_API_URI: &str = "https://api.instantdb.com";

pub struct Auth {
    app_id: String,
    api_uri: String,
    http: reqwest::Client,   // <-- HTTP client (like fetch)
}
```

Three fields. Let's compare with JS:

```javascript
// JS SDK (conceptual)
class Auth {
  constructor(appId) {
    this.appId = appId;
    this.apiUri = "https://api.instantdb.com";
    // fetch is global in JS -- no need to store it
  }
}
```

In Rust, `reqwest::Client` is the equivalent of `fetch`. But unlike `fetch` (which is a global function in JS), `reqwest::Client` is a value you create and own. It manages connection pooling and TLS internally. You store it in the struct so you reuse the same connection pool across requests.

### Creating an Auth handle

```rust
impl Auth {
    pub fn new(app_id: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            api_uri: DEFAULT_API_URI.to_string(),
            http: reqwest::Client::new(),
        }
    }

    pub fn with_api_uri(app_id: &str, api_uri: &str) -> Self {
        Self {
            app_id: app_id.to_string(),
            api_uri: api_uri.trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
        }
    }
}
```

**`trim_end_matches('/')`** -- Strips trailing slashes from the URI so we don't accidentally build `https://api.instantdb.com//runtime/auth/...` with a double slash. Rust's string methods are like JS's but return new strings (Rust strings are immutable by default).

---

## 3. The Response Types

Before we look at the auth methods, let's see what they return:

```rust
/// A user returned from auth operations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct User {
    pub id: String,
    pub email: Option<String>,
    pub refresh_token: String,
}

/// Result of magic code verification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthResult {
    pub user: User,
    #[serde(default)]       // If "created" is missing from JSON, use false
    pub created: bool,
}
```

**New Rust concepts here:**

- **`#[derive(Serialize, Deserialize)]`** -- Auto-generates JSON serialization/deserialization code at compile time. The compiler writes the `from_json` and `to_json` functions for you based on the struct fields.

- **`#[serde(default)]`** -- If the JSON response doesn't include this field, use the type's default value (`false` for `bool`, `None` for `Option`, `0` for numbers). Without this, a missing field would cause a deserialization error.

- **`Option<String>` for email** -- Guest users might not have an email. In JS you'd use `string | null`. In Rust, `Option<String>` means "might be a String, might be None."

### JS vs Rust: Data Types

| JS | Rust |
|---|---|
| `{ id: string, email?: string }` | `pub struct User { pub id: String, pub email: Option<String> }` |
| `JSON.parse(text)` | `serde_json::from_str::<User>(&text)?` |
| Runtime error if shape is wrong | Compile-time generated, runtime error if JSON doesn't match |
| `null` / `undefined` (two kinds of nothing) | `None` (one kind, via `Option<T>`) |

---

## 4. The Magic Code Flow (End to End)

This is the most common auth flow. Let's walk through it step by step.

### Step 1: Send a magic code

```rust
pub async fn send_magic_code(&self, email: &str) -> Result<()> {
    let body = serde_json::json!({
        "app-id": self.app_id,
        "email": email,
    });
    self.post("/runtime/auth/send_magic_code", &body).await?;
    Ok(())
}
```

This is short because the heavy lifting is in the `post()` helper. Let's compare with the JS equivalent:

```javascript
// JS SDK (conceptual)
async sendMagicCode(email) {
  await fetch(`${this.apiUri}/runtime/auth/send_magic_code`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ 'app-id': this.appId, email }),
  });
}
```

The Rust version looks almost identical! The key differences:

- **`serde_json::json!({ ... })`** -- A macro that creates a `serde_json::Value` from JSON-like syntax. It's Rust's equivalent of an object literal, but it creates a dynamic JSON value instead of a typed struct.

- **`self.post(...).await?`** -- Two things happen here. `.await` waits for the async HTTP request to complete. `?` checks if it returned an error and, if so, returns that error immediately from `send_magic_code`. This replaces `try/catch`.

- **`-> Result<()>`** -- The return type says "this might fail." `()` is Rust's "void" -- on success, there's nothing to return. On failure, you get a `ClientError`.

### Step 2: User receives the email and enters the code

(This happens outside your code -- the user checks their email.)

### Step 3: Verify the magic code

```rust
pub async fn sign_in_with_magic_code(
    &self,
    email: &str,
    code: &str,
) -> Result<AuthResult> {
    let body = serde_json::json!({
        "app-id": self.app_id,
        "email": email,
        "code": code,
    });
    let resp = self.post("/runtime/auth/verify_magic_code", &body).await?;

    let user: User = serde_json::from_value(
        resp.get("user").cloned().unwrap_or(resp.clone())
    )
    .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;

    let created = resp.get("created").and_then(|v| v.as_bool()).unwrap_or(false);

    Ok(AuthResult { user, created })
}
```

Let's break down the response parsing:

**`resp.get("user").cloned().unwrap_or(resp.clone())`** -- This handles two possible response shapes:
1. `{"user": {"id": "...", ...}}` -- standard shape, extract the "user" key
2. `{"id": "...", ...}` -- fallback, the response IS the user

In JS: `resp.user || resp`. In Rust, `.get()` returns `Option<&Value>`, `.cloned()` turns the reference into an owned value, and `.unwrap_or()` provides the fallback.

**`.map_err(|e| ClientError::Other(...))?`** -- If deserialization fails, transform the serde error into our `ClientError` type, then propagate it with `?`. This is the Rust pattern for adding context to errors.

### The complete flow:

```rust
// In your app:
let auth = Auth::new("my-app-id");

// Step 1: Send the code
auth.send_magic_code("user@example.com").await?;

// Step 2: User enters code from their email...
let code = "123456";

// Step 3: Verify and sign in
let result = auth.sign_in_with_magic_code("user@example.com", code).await?;
println!("User ID: {}", result.user.id);
println!("Token: {}", result.user.refresh_token);
println!("New user? {}", result.created);

// Step 4: Use the refresh token to connect the Reactor
let config = ConnectionConfig::user("my-app-id", &result.user.refresh_token);
let reactor = Reactor::new(config);
reactor.start().await?;
```

---

## 5. Key Rust Concept: The `?` Operator and `Result<T, E>`

Every auth method returns `Result<T>`, which is shorthand for `Result<T, ClientError>`. This is Rust's answer to exceptions.

### How `Result` works:

```rust
enum Result<T, E> {
    Ok(T),    // Success -- contains the value
    Err(E),   // Failure -- contains the error
}
```

### The `?` operator:

```rust
// This:
let resp = self.post("/runtime/auth/send_magic_code", &body).await?;

// Is shorthand for this:
let resp = match self.post("/runtime/auth/send_magic_code", &body).await {
    Ok(value) => value,
    Err(error) => return Err(error),  // Early return with the error
};
```

Every `?` is a potential early exit. If anything fails, the function returns immediately with the error. No try/catch blocks, no forgotten error paths.

### JS vs Rust: Error Handling

```javascript
// JS: try/catch (easy to forget, errors are untyped)
try {
  const resp = await fetch(url, { method: 'POST', body });
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
  const data = await resp.json();
  return data;
} catch (e) {
  // What type is e? Could be anything.
  throw e;
}
```

```rust
// Rust: Result + ? (compiler enforces handling, errors are typed)
async fn post(&self, path: &str, body: &Value) -> Result<Value> {
    let url = format!("{}{}", self.api_uri, path);
    let resp = self.http
        .post(&url)
        .json(body)                    // Serialize body as JSON
        .send()
        .await
        .map_err(|e| ClientError::Other(format!("HTTP request failed: {}", e)))?;

    let status = resp.status();
    let body: Value = resp
        .json()
        .await
        .map_err(|e| ClientError::Other(format!("failed to read response body: {}", e)))?;

    if !status.is_success() {
        let message = body
            .get("message")
            .and_then(|m| m.as_str())
            .unwrap_or("unknown error");
        return Err(ClientError::AuthFailed(format!(
            "{} (status {})", message, status
        )));
    }

    Ok(body)
}
```

Count the `?` operators -- there are two. Each one is a point where the function can bail out with an error. The compiler guarantees that the caller handles these errors (either with another `?`, a `match`, or `.unwrap()`).

---

## 6. Key Rust Concept: `reqwest` for HTTP

`reqwest` is the standard Rust HTTP client. It is to Rust what `fetch` is to JavaScript, or `axios` is to Node.

### Comparison:

```javascript
// JS: fetch
const resp = await fetch(url, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify(data),
});
const json = await resp.json();
```

```rust
// Rust: reqwest
let resp = self.http
    .post(&url)          // Set method + URL
    .json(body)          // Serialize body AND set Content-Type header
    .send()              // Send the request (returns a Future)
    .await?;             // Wait for response, propagate errors

let json: Value = resp
    .json()              // Deserialize response body
    .await?;             // Wait for body, propagate errors
```

Key differences:
- **Builder pattern** -- `reqwest` uses method chaining (`.post().json().send()`). Each method returns a modified builder. JS `fetch` takes an options object instead.
- **Two `.await` points** -- Sending the request is async. Reading the response body is also async. In JS, `fetch` returns a Response, and `resp.json()` returns another Promise. Same concept, different syntax.
- **`.json(body)` does double duty** -- It serializes the body to JSON AND sets the `Content-Type: application/json` header. No need to do both manually like in JS.

---

## 7. Other Auth Methods

### Token-Based Sign In

```rust
pub async fn sign_in_with_token(&self, refresh_token: &str) -> Result<User> {
    let body = serde_json::json!({
        "app-id": self.app_id,
        "refresh-token": refresh_token,
    });
    let resp = self.post("/runtime/auth/verify_refresh_token", &body).await?;
    let user: User = serde_json::from_value(
        resp.get("user").cloned().unwrap_or(resp.clone())
    )
    .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;
    Ok(user)
}
```

Used when you already have a refresh token (stored from a previous session). Returns a `User` directly -- no `AuthResult` wrapper since the user already exists.

### Guest Sign In

```rust
pub async fn sign_in_as_guest(&self) -> Result<User> {
    let body = serde_json::json!({
        "app-id": self.app_id,
    });
    let resp = self.post("/runtime/auth/sign_in_guest", &body).await?;
    let user: User = serde_json::from_value(
        resp.get("user").cloned().unwrap_or(resp.clone())
    )
    .map_err(|e| ClientError::Other(format!("failed to parse auth response: {}", e)))?;
    Ok(user)
}
```

Creates an anonymous user. No email, no code -- just an app ID. The server creates a new user with a fresh refresh token.

### OAuth

```rust
pub fn create_authorization_url(
    &self,
    client_name: &str,
    redirect_url: &str,
) -> String {
    fn encode(s: &str) -> String {
        s.replace('%', "%25")
            .replace(' ', "%20")
            .replace('&', "%26")
            .replace('=', "%3D")
            .replace('+', "%2B")
            .replace('#', "%23")
    }
    format!(
        "{}/runtime/oauth/start?app_id={}&client_name={}&redirect_uri={}",
        self.api_uri,
        encode(&self.app_id),
        encode(client_name),
        encode(redirect_url),
    )
}
```

This is a **synchronous** function (no `async`, no `Result`). It just builds a URL string. The function defined inside it, `encode`, is a **local function** -- it's only visible inside `create_authorization_url`. Rust allows defining functions inside functions, similar to JS closures but without capturing variables.

**Why manual percent-encoding?** To avoid pulling in a URL-encoding crate for a few simple replacements. Production code would use the `urlencoding` or `percent-encoding` crate instead.

### Sign Out

```rust
pub async fn sign_out(&self, refresh_token: &str) -> Result<()> {
    let body = serde_json::json!({
        "app-id": self.app_id,
        "refresh-token": refresh_token,
    });
    self.post("/runtime/signout", &body).await?;
    Ok(())
}
```

Invalidates the refresh token on the server. Returns `()` (nothing) on success.

---

## 8. Client vs Admin Auth

The `instant-admin` crate has its own auth module for server-side operations. Compare:

### Client-side: Send magic code (user-facing)

```rust
// instant-client/src/auth.rs
pub async fn send_magic_code(&self, email: &str) -> Result<()> {
    let body = serde_json::json!({
        "app-id": self.app_id,
        "email": email,
    });
    self.post("/runtime/auth/send_magic_code", &body).await?;
    Ok(())
}
```

### Admin-side: Create magic code (testing, no email sent)

```rust
// instant-admin/src/auth.rs
pub async fn create_magic_code(&self, email: &str) -> Result<MagicCode> {
    let body = json!({ "email": email });
    let resp = self.post("/admin/magic_code", &body).await?;
    Ok(serde_json::from_value(resp)?)
}
```

Key differences:

| | Client Auth | Admin Auth |
|---|---|---|
| Endpoint prefix | `/runtime/auth/...` | `/admin/...` |
| Authentication | App ID only | App ID + admin token (in headers) |
| Magic code | Sends email to user | Returns code directly (for testing) |
| User management | Sign in/out only | Create, read, delete users |
| Use case | End-user apps | Server-side logic, testing |

### Admin user management:

```rust
// Look up a user
let user = admin.get_user_by_email("alice@example.com").await?;

// Create a refresh token for a user
let user = admin.create_token_by_email("alice@example.com").await?;

// Delete a user
admin.delete_user_by_email("alice@example.com").await?;

// Sign out a user (invalidate their tokens)
admin.sign_out_by_email("alice@example.com").await?;
```

The admin module also uses URL encoding for query parameters:

```rust
fn urlencoded(s: &str) -> String {
    s.replace('%', "%25")
        .replace(' ', "%20")
        .replace('+', "%2B")
        .replace('@', "%40")    // Important for email addresses!
        .replace('&', "%26")
        .replace('=', "%3D")
        .replace('?', "%3F")
}

pub async fn get_user_by_email(&self, email: &str) -> Result<AppUser> {
    let resp = self
        .get(&format!("/admin/users?email={}", urlencoded(email)))
        .await?;
    let user = resp.get("user").cloned().unwrap_or(resp);
    Ok(serde_json::from_value(user)?)
}
```

---

## 9. Key Rust Concept: Serde Serialization Attributes

Auth code is full of serde attributes. Here's a reference:

### `#[derive(Serialize, Deserialize)]`

Auto-generates JSON conversion code. Each field becomes a JSON key with the same name.

```rust
#[derive(Serialize, Deserialize)]
pub struct User {
    pub id: String,           // JSON: "id"
    pub email: Option<String>, // JSON: "email" (or missing if None)
    pub refresh_token: String, // JSON: "refresh_token"
}
```

### `#[serde(rename = "...")]`

The JSON key name differs from the Rust field name:

```rust
#[serde(rename = "app-id")]
app_id: String,
// Rust: self.app_id     JSON: "app-id"

#[serde(rename = "refresh-token")]
refresh_token: Option<String>,
// Rust: self.refresh_token    JSON: "refresh-token"
```

Why? Rust identifiers can't contain hyphens (`app-id` would be parsed as `app` minus `id`). But InstantDB's wire format uses hyphenated keys. `rename` bridges the gap.

### `#[serde(default)]`

Use the type's default value if the field is missing from JSON:

```rust
#[serde(default)]
pub created: bool,    // Missing from JSON -> false

#[serde(default)]
pub user: Option<Value>,  // Missing from JSON -> None
```

### `#[serde(skip_serializing_if = "Option::is_none")]`

Don't include the field in the output JSON if it's `None`:

```rust
#[serde(skip_serializing_if = "Option::is_none")]
admin_token: Option<String>,
// If admin_token is None, the JSON key is omitted entirely
// If admin_token is Some("tok"), JSON gets "__admin-token": "tok"
```

### `serde_json::json!()` macro

Build a dynamic JSON value inline:

```rust
let body = serde_json::json!({
    "app-id": self.app_id,    // String interpolation
    "email": email,            // Variable reference
    "code": code,
});
// Type: serde_json::Value (dynamic, like a JS object)
```

### `serde_json::from_value::<T>(value)`

Deserialize a dynamic `Value` into a typed struct:

```rust
let user: User = serde_json::from_value(json_value)?;
// If the JSON doesn't match User's shape, returns Err
```

---

## Summary: Auth Patterns

| Concept | JS | Rust |
|---|---|---|
| HTTP client | `fetch` (global) | `reqwest::Client` (owned value) |
| JSON body | `JSON.stringify({...})` | `serde_json::json!({...})` or `.json(body)` |
| Response parsing | `await resp.json()` | `resp.json::<Value>().await?` |
| Error handling | `try/catch` | `Result<T, E>` + `?` |
| Null/missing fields | `undefined`, `null` | `Option<T>`, `#[serde(default)]` |
| Field name mismatch | N/A (JS is flexible) | `#[serde(rename = "...")]` |
| HTTP method | `{ method: 'POST' }` | `.post(url)` / `.get(url)` builder |

---

## Exercises

### Exercise 1: Trace the Error Path

Starting from this code:

```rust
let result = auth.sign_in_with_magic_code("user@example.com", "wrong-code").await;
```

The server returns `{"message": "Invalid code", "status": 400}`. Trace the error through these functions:

1. What does `self.post()` do when `status.is_success()` returns `false`?
2. What `ClientError` variant is created?
3. How does the `?` in `sign_in_with_magic_code` propagate it?
4. What does the caller see in `result`?

**Hint:** Read the `post()` helper method carefully -- it checks `status.is_success()` and builds a `ClientError::AuthFailed`.

### Exercise 2: Add a New Auth Method

InstantDB supports signing in with a phone number (hypothetically). Write a `send_sms_code` method that:

1. Takes a `phone: &str` parameter
2. POSTs to `/runtime/auth/send_sms_code`
3. Sends `{"app-id": app_id, "phone": phone}` as the body
4. Returns `Result<()>`

Follow the pattern of `send_magic_code`. What return type do you use? Where does error handling happen?

### Exercise 3: Compare Client and Admin Flows

Write a test scenario (in pseudocode or real Rust) that uses both the client and admin auth modules together:

1. Admin creates a magic code for `"test@example.com"` (no email sent)
2. Client verifies the magic code
3. Client uses the refresh token to sign in with token
4. Admin looks up the user by email to verify they exist
5. Admin signs out the user
6. Client tries to sign in with the (now invalid) token -- what happens?

This is the pattern used in the project's integration tests. Look at `crates/instant-admin/src/auth.rs` for the admin methods.

---

**Next:** [Lesson 7: Rooms & Presence](07-rooms.md) -- Real-time collaboration features built on top of the Reactor.

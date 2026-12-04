//! The HTTP API. Every `/v1` route needs the bearer token; `/healthz` does not.
//! Routes not built yet answer `501 Not Implemented`.

use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};

pub struct AppState {
    pub token: String,
}

pub fn router(state: Arc<AppState>) -> Router {
    let v1 = Router::new()
        .route("/sessions/handshake", post(not_implemented))
        .route("/sessions", get(not_implemented))
        .route("/sessions/{id}", get(not_implemented))
        .route("/sessions/{id}/chunks", post(not_implemented))
        .route("/sessions/{id}/checkpoint", post(not_implemented))
        .route("/sessions/{id}/restore", post(not_implemented))
        .layer(middleware::from_fn_with_state(state.clone(), require_token));

    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .nest("/v1", v1)
        .with_state(state)
}

async fn require_token(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let presented = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    match presented {
        Some(t) if constant_time_eq(t.as_bytes(), state.token.as_bytes()) => {
            Ok(next.run(req).await)
        }
        _ => Err(StatusCode::UNAUTHORIZED),
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn not_implemented() -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use tower::ServiceExt;

    fn app() -> Router {
        router(Arc::new(AppState {
            token: "secret".into(),
        }))
    }

    async fn status(req: axum::http::Request<Body>) -> StatusCode {
        app().oneshot(req).await.unwrap().status()
    }

    #[tokio::test]
    async fn healthz_is_open() {
        let req = axum::http::Request::get("/healthz")
            .body(Body::empty())
            .unwrap();
        assert_eq!(status(req).await, StatusCode::OK);
    }

    #[tokio::test]
    async fn v1_needs_the_token() {
        let bare = axum::http::Request::get("/v1/sessions")
            .body(Body::empty())
            .unwrap();
        assert_eq!(status(bare).await, StatusCode::UNAUTHORIZED);

        let wrong = axum::http::Request::get("/v1/sessions")
            .header(header::AUTHORIZATION, "Bearer nope")
            .body(Body::empty())
            .unwrap();
        assert_eq!(status(wrong).await, StatusCode::UNAUTHORIZED);

        let good = axum::http::Request::get("/v1/sessions")
            .header(header::AUTHORIZATION, "Bearer secret")
            .body(Body::empty())
            .unwrap();
        assert_eq!(status(good).await, StatusCode::NOT_IMPLEMENTED);
    }
}

//! A provider's sign-in, answered in this process.
use super::*;

pub struct Presenter {
    pub cancel: AtomicBool,
    pub calls: AtomicUsize,
    pub requests: std::sync::Mutex<Vec<std::collections::BTreeMap<String, String>>>,
    /// Holds the next presentation.
    pub held: Held,
}

/// A step a test holds: it says it has been reached, then waits until its
/// future is dropped.
type Held = tokio::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>;

async fn hold_if_asked(held: &Held) {
    if let Some(reached) = held.lock().await.take() {
        reached.send(()).unwrap();
        std::future::pending::<()>().await;
    }
}

#[async_trait::async_trait]
impl OAuthPresenter for Presenter {
    fn redirect_uri(&self, _: CloudProvider) -> &str {
        "coven-app://sign-in"
    }
    async fn present(&self, authorization_url: &str) -> Result<SecretText, OAuthError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        hold_if_asked(&self.held).await;
        if self.cancel.load(Ordering::SeqCst) {
            return Err(OAuthError::Cancelled);
        }
        let url = url::Url::parse(authorization_url).unwrap();
        let params: std::collections::BTreeMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(params["redirect_uri"], "coven-app://sign-in");
        self.requests.lock().unwrap().push(params.clone());
        Ok(SecretText::new(format!("coven-app://sign-in?code=app-code&state={}", params["state"])))
    }
}

pub struct TokenServerState {
    pub requests: AtomicUsize,
    /// Holds the next token reply.
    pub held: Held,
}

pub struct SignIn {
    endpoint: String,
    pub presenter: Arc<Presenter>,
    pub server: Arc<TokenServerState>,
    task: tokio::task::JoinHandle<()>,
}

impl SignIn {
    pub async fn new() -> Self {
        let server =
            Arc::new(TokenServerState { requests: AtomicUsize::new(0), held: Held::default() });
        let router = Router::new().fallback(|State(server): State<Arc<TokenServerState>>| async move {
            let n = server.requests.fetch_add(1, Ordering::SeqCst);
            hold_if_asked(&server.held).await;
            Json(serde_json::json!({"access_token": format!("access-{n}"), "refresh_token": format!("refresh-{n}"), "token_type": "Bearer", "expires_in": 3600}))
        }).with_state(server.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        Self {
            endpoint,
            presenter: Arc::new(Presenter {
                cancel: AtomicBool::new(false),
                calls: AtomicUsize::new(0),
                requests: std::sync::Mutex::new(Vec::new()),
                held: Held::default(),
            }),
            server,
            task,
        }
    }
    pub fn configure(&self, builder: CovenBuilder) -> CovenBuilder {
        builder.oauth_clients(self.clients()).oauth_presenter(self.presenter.clone())
    }
    pub fn presentation_count(&self) -> usize {
        self.presenter.calls.load(Ordering::SeqCst)
    }
    pub fn request_count(&self) -> usize {
        self.server.requests.load(Ordering::SeqCst)
    }
    pub fn clients(&self) -> OAuthClients {
        OAuthClients::new(
            Some(DropboxClients::Both {
                app_folder_key: "dropbox-folder".into(),
                full_dropbox_key: "dropbox".into(),
            }),
            Some("onedrive".into()),
        )
        .with_token_endpoint(self.endpoint.clone())
    }
}

impl Drop for SignIn {
    fn drop(&mut self) {
        self.task.abort();
    }
}

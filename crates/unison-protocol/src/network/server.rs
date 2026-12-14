use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::codec::{Codec, Encodable, JsonCodec};

use super::NetworkError;
use super::datagram_channel::{DatagramChannel, encode_varint};
use super::identity::{ChannelDirection, ChannelInfo, ChannelStatus, ServerIdentity};

/// 接続イベント通知
///
/// `connection_id` は接続ごとに一意 (= [`ConnectionContext::connection_id`])。
/// `remote_addr` は NAT 越しの再 dial や同一 host からの複数 ingress で容易に
/// 衝突するため、 接続の同定には `connection_id` を使うこと。
///
/// [`ConnectionContext::connection_id`]: super::context::ConnectionContext::connection_id
#[derive(Debug, Clone)]
pub enum ConnectionEvent {
    /// 新しい接続が確立された
    Connected {
        connection_id: Uuid,
        remote_addr: SocketAddr,
        context: Arc<super::context::ConnectionContext>,
    },
    /// 接続が切断された
    Disconnected {
        connection_id: Uuid,
        remote_addr: SocketAddr,
    },
}

/// [`ProtocolServer::subscribe_connection_events()`] が返す接続イベントレシーバー
///
/// `tokio::sync::broadcast::Receiver<ConnectionEvent>` のラッパーで、
/// [`RecvError::Lagged`](tokio::sync::broadcast::error::RecvError::Lagged)
/// を透過的にスキップするヘルパーメソッドを提供する。
pub struct ConnectionEventReceiver {
    inner: tokio::sync::broadcast::Receiver<ConnectionEvent>,
}

impl ConnectionEventReceiver {
    /// 内部の broadcast::Receiver を直接参照する
    pub fn inner(&mut self) -> &mut tokio::sync::broadcast::Receiver<ConnectionEvent> {
        &mut self.inner
    }

    /// 次のイベントを受信する（`broadcast::Receiver::recv()` の委譲）
    ///
    /// `Lagged` エラーが発生した場合はそのまま呼び出し元に返す。
    /// `Lagged` を自動スキップしたい場合は [`recv_skip_lagged()`](Self::recv_skip_lagged) を使用する。
    pub async fn recv(
        &mut self,
    ) -> Result<ConnectionEvent, tokio::sync::broadcast::error::RecvError> {
        self.inner.recv().await
    }

    /// 次のイベントを受信する（`Lagged` エラー時は自動スキップして最新から再開）
    ///
    /// subscriber の処理が遅延し、バッファの古いイベントが上書きされた場合
    /// (`RecvError::Lagged`)、エラーを無視して最新のイベントから受信を再開する。
    ///
    /// チャネルが閉じられた場合は `RecvError::Closed` を返す。
    ///
    /// # 例
    ///
    /// ```rust,no_run
    /// # use unison::ProtocolServer;
    /// # async fn example(server: &ProtocolServer) {
    /// let mut rx = server.subscribe_connection_events();
    /// loop {
    ///     match rx.recv_skip_lagged().await {
    ///         Ok(event) => { /* イベント処理 */ }
    ///         Err(_closed) => break,
    ///     }
    /// }
    /// # }
    /// ```
    pub async fn recv_skip_lagged(
        &mut self,
    ) -> Result<ConnectionEvent, tokio::sync::broadcast::error::RecvError> {
        let mut total_skipped: u64 = 0;
        loop {
            match self.inner.recv().await {
                Ok(event) => return Ok(event),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    total_skipped += n;
                    tracing::warn!(
                        skipped = n,
                        total_skipped,
                        "接続イベントが {} 件遅延、スキップして最新から再開（累計: {} 件）",
                        n,
                        total_skipped
                    );
                    continue;
                }
                Err(e @ tokio::sync::broadcast::error::RecvError::Closed) => return Err(e),
            }
        }
    }
}

/// チャネルハンドラー型（接続コンテキスト + UnisonStreamを受け取る）
pub type ChannelHandler = Arc<
    dyn Fn(
            Arc<super::context::ConnectionContext>,
            super::stream::UnisonStream,
        ) -> Pin<Box<dyn futures_util::Future<Output = Result<(), NetworkError>> + Send>>
        + Send
        + Sync,
>;

/// Datagram channel handler 型 (v0.10.0 で追加)
///
/// 接続ごとに一度だけ invoke される。 `DatagramChannel<JsonCodec>` を受け取り、
/// 内部で `recv_event` / `send_event` の loop を回すのが典型。
pub type DatagramChannelHandler = Arc<
    dyn Fn(DatagramChannel<JsonCodec>) -> Pin<Box<dyn futures_util::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

/// Datagram channel の registry エントリ (= name に紐づく channel_id + handler)
pub(crate) struct DatagramHandlerEntry {
    pub(crate) channel_id: u64,
    pub(crate) handler: DatagramChannelHandler,
}

/// サーバーのライフサイクルを管理するハンドル
///
/// `listener(..).spawn()` が返す。shutdown シグナル送信と完了待ちを提供。
pub struct ServerHandle {
    join_handle: JoinHandle<Result<(), NetworkError>>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    local_addr: SocketAddr,
}

impl ServerHandle {
    /// サーバーをグレースフルにシャットダウンし、完了を待つ
    pub async fn shutdown(mut self) -> Result<(), NetworkError> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.join_handle
            .await
            .map_err(|e| NetworkError::Quic(format!("Server task panicked: {}", e)))?
    }

    /// サーバータスクが終了済みかどうか
    pub fn is_finished(&self) -> bool {
        self.join_handle.is_finished()
    }

    /// サーバーがバインドしたローカルアドレスを取得
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

/// プロトコルサーバー実装
pub struct ProtocolServer {
    /// サーバー識別情報
    server_name: String,
    server_version: String,
    server_namespace: String,
    /// チャネルハンドラー（チャネル名 → ハンドラー関数）
    channel_handlers: Arc<RwLock<HashMap<String, ChannelHandler>>>,
    /// Datagram channel handlers (v0.10.0 で追加、 name → channel_id + handler)
    datagram_channel_handlers: Arc<RwLock<HashMap<String, DatagramHandlerEntry>>>,
    /// Active connections (= broadcast 配信先、 connection_id → Connection)
    ///
    /// key は接続ごとに一意な `connection_id`。 `remote_addr` を key にすると NAT
    /// 越しの再 dial や同一 host からの raw QUIC + WebTransport 併用で衝突し、
    /// 2 本目の登録が 1 本目を silent に上書きしてしまう。
    ///
    /// transport 非依存。 raw QUIC / WebTransport どちらの接続も
    /// [`UnisonConn`](super::conn::UnisonConn) trait object として保持する。
    active_connections: Arc<RwLock<HashMap<Uuid, Arc<dyn super::conn::UnisonConn>>>>,
    /// 接続イベント broadcast チャネル（複数サブスクライバ対応）
    connection_event_tx: tokio::sync::broadcast::Sender<ConnectionEvent>,
}

impl ProtocolServer {
    pub fn new() -> Self {
        // capacity 64: 接続イベント（Connected/Disconnected）は接続ライフサイクルに
        // 紐づく低頻度イベントのため、64 件のバッファで十分な余裕がある。
        // 仮に超過した場合は RecvError::Lagged が返り、recv_skip_lagged() で対処可能。
        let (tx, _) = tokio::sync::broadcast::channel(64);
        Self {
            server_name: "unison".to_string(),
            server_version: env!("CARGO_PKG_VERSION").to_string(),
            server_namespace: "default".to_string(),
            channel_handlers: Arc::new(RwLock::new(HashMap::new())),
            datagram_channel_handlers: Arc::new(RwLock::new(HashMap::new())),
            active_connections: Arc::new(RwLock::new(HashMap::new())),
            connection_event_tx: tx,
        }
    }

    /// サーバー識別情報を設定して作成
    pub fn with_identity(name: &str, version: &str, namespace: &str) -> Self {
        Self {
            server_name: name.to_string(),
            server_version: version.to_string(),
            server_namespace: namespace.to_string(),
            ..Self::new()
        }
    }

    /// サーバー実行状態の確認
    /// 登録済みチャネルからServerIdentityを構築
    pub async fn build_identity(&self) -> ServerIdentity {
        let mut identity = ServerIdentity::new(
            &self.server_name,
            &self.server_version,
            &self.server_namespace,
        );

        // チャネルハンドラーからChannelInfoを構築
        let handlers = self.channel_handlers.read().await;
        for channel_name in handlers.keys() {
            identity.add_channel(ChannelInfo {
                name: channel_name.clone(),
                direction: ChannelDirection::Bidirectional,
                lifetime: "persistent".to_string(),
                status: ChannelStatus::Available,
            });
        }

        identity
    }

    /// `unison.discovery` channel を有効化する。 server 自身の protocol KDL を
    /// runtime fetch できるようにする (= Unison Hailing Epic の P1 deliverable)。
    ///
    /// 内部で [`ProtocolCache`](super::protocol_cache::ProtocolCache) を build
    /// し、 [`register_channel`](Self::register_channel) で
    /// [`DISCOVERY_CHANNEL_NAME`](super::discovery::DISCOVERY_CHANNEL_NAME) を
    /// 登録する。 同 name で 2 度呼ぶと既存 entry が replace される。
    ///
    /// 設計: `spec/04-discovery/SPEC.md`
    ///
    /// # Errors
    /// `kdl` が parse できない or `protocol` block を欠く場合は
    /// [`NetworkError::Protocol`] を返す。
    ///
    /// # Example
    ///
    /// ```ignore
    /// let server = ProtocolServer::new();
    /// let kdl = std::fs::read_to_string("schemas/my_protocol.kdl")?;
    /// server.enable_discovery(kdl).await?;
    /// // 他 channel を register、 listen 開始...
    /// ```
    pub async fn enable_discovery(&self, kdl: impl Into<String>) -> Result<(), NetworkError> {
        let cache = Arc::new(super::protocol_cache::ProtocolCache::new(kdl)?);
        self.register_channel(
            super::discovery::DISCOVERY_CHANNEL_NAME,
            move |_ctx, stream| {
                let cache = Arc::clone(&cache);
                async move { super::discovery::handle_channel(cache, stream).await }
            },
        )
        .await;
        Ok(())
    }

    /// connection-level 認証を有効化する (= `unison.auth` channel を登録)。
    ///
    /// client が接続直後に `unison.auth` を open して credential を1回提示すると、
    /// `verifier` (= app 注入の policy) で検証し、 成功なら principal を **その connection の
    /// [`ConnectionContext`](super::context::ConnectionContext)** に立てる。以降、 各 channel
    /// handler は `ctx.principal()` を引いて authZ gate できる (= per-message scope check、
    /// per-frame に auth byte 0)。
    ///
    /// `enable_discovery` と同型の opt-in API。呼ばなければ認証は無効 (= 従来通り・非破壊)。
    ///
    /// # mechanism / policy 分離
    /// このメソッドは「credential を受け取り verifier に渡し principal を立てる」配管
    /// (= mechanism) のみを提供する。credential / principal の中身 (Creo ID JWT 等) は
    /// `verifier` (= policy) が解釈し、 library は一切関知しない
    /// ([`CertSource`](super::cert::CertSource) が trust model を選ばないのと同型)。
    ///
    /// 設計: `design/connection-auth.md`
    ///
    /// # Example
    ///
    /// ```ignore
    /// let server = ProtocolServer::new();
    /// server.enable_auth(|credential: Vec<u8>| async move {
    ///     verify_creo_id(&credential).await   // app の policy
    ///         .map(|user| std::sync::Arc::new(user) as Principal)
    /// }).await;
    /// ```
    pub async fn enable_auth<V, Fut>(&self, verifier: V)
    where
        V: Fn(Vec<u8>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Option<super::context::Principal>> + Send + 'static,
    {
        let verifier: super::auth::Verifier = Arc::new(move |credential| {
            Box::pin(verifier(credential))
                as std::pin::Pin<
                    Box<dyn std::future::Future<Output = Option<super::context::Principal>> + Send>,
                >
        });
        self.register_channel(super::auth::AUTH_CHANNEL_NAME, move |ctx, stream| {
            let verifier = Arc::clone(&verifier);
            async move { super::auth::handle_channel(verifier, ctx, stream).await }
        })
        .await;
    }

    /// チャネルハンドラーを登録
    pub async fn register_channel<F, Fut>(&self, name: &str, handler: F)
    where
        F: Fn(Arc<super::context::ConnectionContext>, super::stream::UnisonStream) -> Fut
            + Send
            + Sync
            + 'static,
        Fut: futures_util::Future<Output = Result<(), NetworkError>> + Send + 'static,
    {
        let handler = Arc::new(
            move |ctx: Arc<super::context::ConnectionContext>,
                  stream: super::stream::UnisonStream| {
                Box::pin(handler(ctx, stream))
                    as Pin<Box<dyn futures_util::Future<Output = Result<(), NetworkError>> + Send>>
            },
        );

        let mut handlers = self.channel_handlers.write().await;
        handlers.insert(name.to_string(), handler);
    }

    /// Datagram channel handler を登録 (v0.10.0 で追加)
    ///
    /// `name` と `channel_id` (= KDL schema 由来) のペアで一意、 connection 毎に
    /// handler が一度 invoke される。 handler 内で `chan.recv_event` の loop を
    /// 回すのが典型。
    ///
    /// 同 name で再登録すると **古い entry を replace**。
    pub async fn register_channel_datagram<F, Fut>(&self, name: &str, channel_id: u64, handler: F)
    where
        F: Fn(DatagramChannel<JsonCodec>) -> Fut + Send + Sync + 'static,
        Fut: futures_util::Future<Output = ()> + Send + 'static,
    {
        let handler: DatagramChannelHandler = Arc::new(move |chan: DatagramChannel<JsonCodec>| {
            Box::pin(handler(chan)) as Pin<Box<dyn futures_util::Future<Output = ()> + Send>>
        });
        let mut handlers = self.datagram_channel_handlers.write().await;
        handlers.insert(
            name.to_string(),
            DatagramHandlerEntry {
                channel_id,
                handler,
            },
        );
    }

    /// 全 active connection に対して datagram channel event を broadcast (v0.10.0)
    ///
    /// `channel_name` から `channel_id` を解決、 event を encode して varint prefix を
    /// 付け、 active な全 connection の `send_datagram` を呼ぶ。
    ///
    /// 戻り値は配送成功した connection 数 (= datagram は best-effort なので失敗は warn log
    /// のみで継続)。
    pub async fn broadcast<T, C>(
        &self,
        channel_name: &str,
        event: &T,
    ) -> Result<usize, NetworkError>
    where
        T: Encodable<C>,
        C: Codec,
    {
        let channel_id = {
            let handlers = self.datagram_channel_handlers.read().await;
            handlers
                .get(channel_name)
                .map(|entry| entry.channel_id)
                .ok_or_else(|| NetworkError::HandlerNotFound {
                    method: format!("datagram channel: {}", channel_name),
                })?
        };

        let encoded = event.encode().map_err(NetworkError::Codec)?;
        let mut payload =
            Vec::with_capacity(super::datagram_channel::VARINT_MAX_LEN + encoded.len());
        encode_varint(channel_id, &mut payload);
        payload.extend_from_slice(&encoded);

        let connections = self.active_connections.read().await;
        let mut success = 0usize;
        for connection in connections.values() {
            match connection.send_datagram(payload.clone().into()) {
                Ok(()) => success += 1,
                Err(e) => {
                    tracing::debug!(
                        "Broadcast to {}: send_datagram failed: {} (continuing)",
                        connection.remote_address(),
                        e
                    );
                }
            }
        }
        Ok(success)
        // 注: datagram は best-effort。 transport を問わず失敗は warn のみで継続。
    }

    /// Datagram handler の snapshot を取得 (= quic.rs::handle_connection 用、 内部 API)
    pub(crate) async fn snapshot_datagram_handlers(
        &self,
    ) -> Vec<(String, u64, DatagramChannelHandler)> {
        let handlers = self.datagram_channel_handlers.read().await;
        handlers
            .iter()
            .map(|(name, entry)| (name.clone(), entry.channel_id, Arc::clone(&entry.handler)))
            .collect()
    }

    /// Active connection を登録 (= dispatch::handle_connection 用、 内部 API)
    pub(crate) async fn add_active_connection(
        &self,
        connection_id: Uuid,
        connection: Arc<dyn super::conn::UnisonConn>,
    ) {
        self.active_connections
            .write()
            .await
            .insert(connection_id, connection);
    }

    /// Active connection を解除 (= dispatch::handle_connection 用、 内部 API)
    pub(crate) async fn remove_active_connection(&self, connection_id: Uuid) {
        self.active_connections.write().await.remove(&connection_id);
    }

    /// Active connection 数 (= 主に test / debug 用)
    pub async fn active_connection_count(&self) -> usize {
        self.active_connections.read().await.len()
    }

    /// 接続イベントを購読する
    ///
    /// 接続/切断時に [`ConnectionEvent`] を受信できる。
    /// 複数のサブスクライバが同時に購読可能。
    ///
    /// # Lagged エラーについて
    ///
    /// 内部は `tokio::sync::broadcast` チャネル（capacity: 64）で実装されている。
    /// subscriber の消費が追いつかず、バッファが一巡すると古いイベントが破棄され、
    /// 次回の `recv()` で [`RecvError::Lagged(n)`](tokio::sync::broadcast::error::RecvError::Lagged)
    /// が返る（`n` はスキップされたイベント数）。
    ///
    /// `Lagged` を手動でハンドリングする場合は [`ConnectionEventReceiver::recv()`] を使用し、
    /// 自動的にスキップして最新から再開したい場合は
    /// [`ConnectionEventReceiver::recv_skip_lagged()`] を使用する。
    ///
    /// # 例
    ///
    /// ```rust,no_run
    /// # use unison::ProtocolServer;
    /// # async fn example(server: &ProtocolServer) {
    /// let mut rx = server.subscribe_connection_events();
    ///
    /// // Lagged を自動スキップして受信
    /// match rx.recv_skip_lagged().await {
    ///     Ok(event) => { /* イベント処理 */ }
    ///     Err(_closed) => { /* チャネル閉鎖 */ }
    /// }
    /// # }
    /// ```
    pub fn subscribe_connection_events(&self) -> ConnectionEventReceiver {
        ConnectionEventReceiver {
            inner: self.connection_event_tx.subscribe(),
        }
    }

    /// 接続イベントを送信（内部用）
    pub(crate) fn emit_connection_event(&self, event: ConnectionEvent) {
        let _ = self.connection_event_tx.send(event);
    }

    /// チャネルハンドラーを取得
    pub async fn get_channel_handler(&self, name: &str) -> Option<ChannelHandler> {
        let handlers = self.channel_handlers.read().await;
        handlers.get(name).cloned()
    }

    /// 確立済みの接続 1 本を、 接続が終わるまで捌く。
    ///
    /// raw QUIC / WebTransport の ingress が内部で行っているのと同じ処理
    /// (= identity handshake → channel routing → datagram handler) を、 任意の
    /// [`UnisonConn`](super::conn::UnisonConn) に対して行う。 axum 等の既存 HTTP
    /// ルーターで WebSocket を upgrade し、
    /// [`WebSocketMuxConn`](super::websocket::WebSocketMuxConn) を渡す用途を想定する。
    pub async fn serve_connection(
        self: &Arc<Self>,
        conn: Arc<dyn super::conn::UnisonConn>,
    ) -> Result<(), NetworkError> {
        let ctx = Arc::new(super::context::ConnectionContext::new());
        super::dispatch::handle_connection(conn, Arc::clone(self), ctx)
            .await
            .map_err(|e| NetworkError::Connection(format!("{e:#}")))
    }

    /// 待ち受けの設定を組み立てる ([`ServerListener`])。
    ///
    /// 起動方法 (block / background) と TLS 証明書の指定を 1 本の builder に集約する。
    /// `Arc<Self>` を受けるのは、 起動後も `broadcast` 等で server を参照できるように
    /// するため。 by-value で持っている場合は `Arc::new(server).listener(addr)`。
    ///
    /// ```rust,no_run
    /// # use std::sync::Arc;
    /// # use unison::ProtocolServer;
    /// # async fn f(server: Arc<ProtocolServer>) -> Result<(), Box<dyn std::error::Error>> {
    /// // background で起動して handle を得る
    /// let handle = server.clone().listener("[::1]:8080").spawn().await?;
    /// handle.shutdown().await?;
    /// # Ok(()) }
    /// ```
    pub fn listener(self: Arc<Self>, addr: &str) -> ServerListener {
        ServerListener {
            server: self,
            addr: addr.to_string(),
            cert: None,
        }
    }
}

impl Default for ProtocolServer {
    fn default() -> Self {
        Self::new()
    }
}

/// 待ち受けの設定を組み立てる builder ([`ProtocolServer::listener`] が返す)。
///
/// 起動は [`spawn`](Self::spawn) (= background、 [`ServerHandle`] を返す) か
/// [`run`](Self::run) (= 終了までブロック) のどちらかで終える。
pub struct ServerListener {
    server: Arc<ProtocolServer>,
    addr: String,
    cert: Option<super::cert::CertSource>,
}

impl ServerListener {
    /// TLS 証明書の出所を指定する。
    ///
    /// 未指定なら [`CertSource::dev_localhost`](super::cert::CertSource::dev_localhost)
    /// (= **DEV ONLY**、 loopback 向けの自己署名)。 非 loopback で公開する場合は
    /// mesh CA や実証明書を明示すること。
    pub fn cert(mut self, cert: super::cert::CertSource) -> Self {
        self.cert = Some(cert);
        self
    }

    /// background で待ち受けを開始し、 [`ServerHandle`] を返す。
    pub async fn spawn(self) -> Result<ServerHandle, NetworkError> {
        let quic_server = self.build_quic().await?;

        let local_addr = quic_server
            .local_addr()
            .ok_or_else(|| NetworkError::Quic("Server not bound".to_string()))?;

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();

        tracing::info!("Unison Protocol server spawned on {} via QUIC", local_addr);

        let join_handle = tokio::spawn(async move {
            quic_server
                .start_with_shutdown(shutdown_rx)
                .await
                .map_err(|e| NetworkError::Quic(e.to_string()))
        });

        Ok(ServerHandle {
            join_handle,
            shutdown_tx: Some(shutdown_tx),
            local_addr,
        })
    }

    /// 現在の task で待ち受ける (= 接続受付が終わるまでブロック)。
    pub async fn run(self) -> Result<(), NetworkError> {
        let addr = self.addr.clone();
        let quic_server = self.build_quic().await?;

        tracing::info!("Unison Protocol server listening on {} via QUIC", addr);

        quic_server
            .start()
            .await
            .map_err(|e| NetworkError::Quic(e.to_string()))
    }

    /// bind 済みの [`QuicServer`](super::quic::QuicServer) を組み立てる。
    async fn build_quic(self) -> Result<super::quic::QuicServer, NetworkError> {
        let cert = self
            .cert
            .unwrap_or_else(super::cert::CertSource::dev_localhost);
        let mut quic_server = super::quic::QuicServer::builder(self.server)
            .cert_source(cert)
            .build();
        quic_server
            .bind(&self.addr)
            .await
            .map_err(|e| NetworkError::Quic(e.to_string()))?;
        Ok(quic_server)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_server_creation() {
        let server = ProtocolServer::new();
        assert_eq!(server.active_connection_count().await, 0);
    }

    /// 同一 remote_addr の 2 接続が互いを追い出さないこと。
    ///
    /// NAT 越しの再 dial や、 同一 host からの raw QUIC + WebTransport 併用で
    /// `SocketAddr` は容易に衝突する。 台帳の key は接続ごとに一意な
    /// `connection_id` でなければ、 2 本目の登録が 1 本目を silent に上書きし、
    /// 1 本目の切断が 2 本目を broadcast 配信先から消してしまう。
    #[tokio::test]
    async fn active_connections_are_keyed_per_connection_not_per_addr() {
        use super::super::test_support::MockConn;
        use uuid::Uuid;

        let server = ProtocolServer::new();
        let addr: SocketAddr = "127.0.0.1:4433".parse().unwrap();

        let id_a = Uuid::new_v4();
        let id_b = Uuid::new_v4();
        server
            .add_active_connection(id_a, Arc::new(MockConn::new(addr)))
            .await;
        server
            .add_active_connection(id_b, Arc::new(MockConn::new(addr)))
            .await;

        assert_eq!(
            server.active_connection_count().await,
            2,
            "同一 addr でも別接続なら 2 件保持されるべき"
        );

        // 1 本目の切断は 2 本目を消さない
        server.remove_active_connection(id_a).await;
        assert_eq!(
            server.active_connection_count().await,
            1,
            "片方の切断でもう片方が台帳から消えてはならない"
        );
    }

    #[tokio::test]
    async fn test_server_lifecycle() {
        let server = ProtocolServer::new();

        // チャネルハンドラーを登録
        server
            .register_channel("ping", |_ctx, _stream| async { Ok(()) })
            .await;

        // チャネルハンドラーが取得できること
        let handler = server.get_channel_handler("ping").await;
        assert!(handler.is_some());
    }

    #[tokio::test]
    async fn test_recv_skip_lagged_normal() {
        // 通常のイベント受信が正しく動作すること
        let server = ProtocolServer::new();
        let mut rx = server.subscribe_connection_events();

        let addr: SocketAddr = "127.0.0.1:9999".parse().unwrap();
        server.emit_connection_event(ConnectionEvent::Disconnected {
            connection_id: Uuid::new_v4(),
            remote_addr: addr,
        });

        let event = rx.recv_skip_lagged().await.unwrap();
        match event {
            ConnectionEvent::Disconnected { remote_addr, .. } => {
                assert_eq!(remote_addr, addr);
            }
            _ => panic!("Expected Disconnected event"),
        }
    }

    #[tokio::test]
    async fn test_recv_skip_lagged_skips_lagged() {
        // capacity を超えるイベントを送信し、recv_skip_lagged が Lagged をスキップすること
        let (tx, _) = tokio::sync::broadcast::channel::<ConnectionEvent>(2);

        let mut rx = ConnectionEventReceiver {
            inner: tx.subscribe(),
        };

        let addr: SocketAddr = "127.0.0.1:8001".parse().unwrap();

        // capacity(2) を超える 4 件を送信 → subscriber は Lagged になる
        for _ in 0..4 {
            let _ = tx.send(ConnectionEvent::Disconnected {
                connection_id: Uuid::new_v4(),
                remote_addr: addr,
            });
        }

        // recv_skip_lagged は Lagged をスキップして最新のイベントを返す
        let event = rx.recv_skip_lagged().await.unwrap();
        match event {
            ConnectionEvent::Disconnected { remote_addr, .. } => {
                assert_eq!(remote_addr, addr);
            }
            _ => panic!("Expected Disconnected event"),
        }
    }

    #[tokio::test]
    async fn test_recv_skip_lagged_returns_closed() {
        // sender がドロップされた場合に Closed が返ること
        let (tx, _) = tokio::sync::broadcast::channel::<ConnectionEvent>(2);

        let mut rx = ConnectionEventReceiver {
            inner: tx.subscribe(),
        };

        // sender をドロップ
        drop(tx);

        let result = rx.recv_skip_lagged().await;
        assert!(result.is_err());
        match result.unwrap_err() {
            tokio::sync::broadcast::error::RecvError::Closed => {}
            other => panic!("Expected Closed, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_recv_delegates_directly() {
        // recv() は Lagged エラーをそのまま返すこと（スキップしない）
        let (tx, _) = tokio::sync::broadcast::channel::<ConnectionEvent>(2);

        let mut rx = ConnectionEventReceiver {
            inner: tx.subscribe(),
        };

        let addr: SocketAddr = "127.0.0.1:8002".parse().unwrap();

        // capacity を超える送信
        for _ in 0..4 {
            let _ = tx.send(ConnectionEvent::Disconnected {
                connection_id: Uuid::new_v4(),
                remote_addr: addr,
            });
        }

        // recv() は Lagged をそのまま返す
        let result = rx.recv().await;
        assert!(result.is_err());
        match result.unwrap_err() {
            tokio::sync::broadcast::error::RecvError::Lagged(n) => {
                assert!(n > 0, "Lagged count should be > 0");
            }
            other => panic!("Expected Lagged, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_inner_access() {
        // inner() 経由で broadcast::Receiver に直接アクセスして recv() できること
        let server = ProtocolServer::new();
        let mut rx = server.subscribe_connection_events();

        let addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
        server.emit_connection_event(ConnectionEvent::Disconnected {
            connection_id: Uuid::new_v4(),
            remote_addr: addr,
        });

        // inner() で内部の broadcast::Receiver を取得し、直接 recv() する
        let event = rx.inner().recv().await.unwrap();
        match event {
            ConnectionEvent::Disconnected { remote_addr, .. } => {
                assert_eq!(remote_addr, addr);
            }
            _ => panic!("Expected Disconnected event"),
        }
    }

    #[tokio::test]
    async fn test_lagged_skip_then_new_event() {
        // Lagged → スキップ → 新規イベント正常受信の連続フローテスト
        let (tx, _) = tokio::sync::broadcast::channel::<ConnectionEvent>(2);

        let mut rx = ConnectionEventReceiver {
            inner: tx.subscribe(),
        };

        let addr: SocketAddr = "127.0.0.1:7002".parse().unwrap();

        // capacity(2) を超える 4 件を送信 → subscriber は Lagged になる
        for _ in 0..4 {
            let _ = tx.send(ConnectionEvent::Disconnected {
                connection_id: Uuid::new_v4(),
                remote_addr: addr,
            });
        }

        // recv_skip_lagged で Lagged をスキップして最新イベントを受信
        let event = rx.recv_skip_lagged().await.unwrap();
        match &event {
            ConnectionEvent::Disconnected { remote_addr, .. } => {
                assert_eq!(*remote_addr, addr);
            }
            _ => panic!("Expected Disconnected event after lagged skip"),
        }

        // バッファに残っているイベントを消費
        // capacity 2 で 4 件送信後にスキップ → 残り 1 件が取得可能な場合がある
        while rx.inner().try_recv().is_ok() {}

        // Lagged 回復後に新しいイベントを送信
        let new_addr: SocketAddr = "127.0.0.1:7003".parse().unwrap();
        let _ = tx.send(ConnectionEvent::Connected {
            connection_id: Uuid::new_v4(),
            remote_addr: new_addr,
            context: Arc::new(super::super::context::ConnectionContext::new()),
        });

        // 新しいイベントが recv_skip_lagged で正常に受信できること
        let new_event = rx.recv_skip_lagged().await.unwrap();
        match new_event {
            ConnectionEvent::Connected { remote_addr, .. } => {
                assert_eq!(remote_addr, new_addr);
            }
            _ => panic!("Expected Connected event for new address"),
        }
    }
}

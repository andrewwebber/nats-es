//! Private JetStream fixture: never return a writable client before checking the child.
use std::{
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::Duration,
};
use uuid::Uuid;

pub struct Server {
    child: Option<Child>,
    pub dir: PathBuf,
    pub name: String,
    password: String,
}

impl Server {
    pub fn start() -> Self {
        let dir = std::env::temp_dir().join(format!("nats-replay-{}", Uuid::new_v4().simple()));
        Self::try_start(dir, "nats-server", false).unwrap()
    }

    // The guard owns the directory immediately after creation, even on spawn or setup failure.
    pub fn try_start(dir: PathBuf, executable: &str, invalid_config: bool) -> Result<Self, String> {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(|e| e.to_string())?;
        let id = Uuid::new_v4().simple().to_string();
        let mut server = Self {
            child: None,
            dir,
            name: format!("replay_{id}"),
            password: Uuid::new_v4().simple().to_string(),
        };
        let config = server.dir.join("nats.conf");
        let contents = if invalid_config {
            "invalid {".to_owned()
        } else {
            format!(
                "host: 127.0.0.1\nport: -1\nserver_name: {}\nauthorization {{ user: test, password: \"{}\" }}\njetstream {{ domain: leaf, store_dir: '{}' }}\n",
                server.name,
                server.password,
                server.dir.display()
            )
        };
        std::fs::write(&config, contents).map_err(|e| e.to_string())?;
        let log =
            std::fs::File::create(server.dir.join("server.log")).map_err(|e| e.to_string())?;
        server.child = Some(
            Command::new(executable)
                .arg("-c")
                .arg(config)
                .arg("--ports_file_dir")
                .arg(&server.dir)
                .stdout(Stdio::null())
                .stderr(Stdio::from(log))
                .spawn()
                .map_err(|e| e.to_string())?,
        );
        Ok(server)
    }

    #[allow(dead_code)] // Used by the library's fault tests, not the integration-test crate.
    pub fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }

    // Fault injection only: let this attempt authenticate to a distinct private peer,
    // while retaining its own child, ports-file path, and expected server name.
    #[allow(dead_code)]
    pub async fn redirect_to(&mut self, peer: &Self) {
        let own_ports = self.dir.join(format!("nats-server_{}.ports", self.pid()));
        let peer_ports = peer.dir.join(format!("nats-server_{}.ports", peer.pid()));
        let data = std::fs::read(peer_ports).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if std::fs::read(&own_ports)
                    .ok()
                    .and_then(|data| serde_json::from_slice::<serde_json::Value>(&data).ok())
                    .is_some()
                {
                    break;
                }
                assert!(self.child.as_mut().unwrap().try_wait().unwrap().is_none());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        self.password.clone_from(&peer.password);
        std::fs::write(own_ports, data).unwrap();
    }

    #[allow(dead_code)]
    pub fn is_running(&mut self) -> bool {
        self.child.as_mut().unwrap().try_wait().unwrap().is_none()
    }

    /// Consumes the guard: every error drops the child and its private store.
    pub async fn connect_as(
        mut self,
        expected: &str,
    ) -> Result<(Self, async_nats::Client), String> {
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let child = self.child.as_mut().ok_or("missing child")?;
            let ports = self.dir.join(format!("nats-server_{}.ports", child.id()));
            loop {
                if let Some(status) = child.try_wait().map_err(|e| e.to_string())? {
                    return Err(format!("child exited: {status}"));
                }
                // A partially written file is retried within the same deadline, never via .env.
                let address = std::fs::read(&ports)
                    .ok()
                    .and_then(|data| serde_json::from_slice::<serde_json::Value>(&data).ok())
                    .and_then(|data| {
                        data.get("nats")?
                            .as_array()?
                            .first()?
                            .as_str()?
                            .strip_prefix("nats://")?
                            .parse::<std::net::SocketAddr>()
                            .ok()
                    })
                    .filter(|address| {
                        address.ip() == std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                            && address.port() != 0
                    });
                if let Some(address) = address {
                    let options = async_nats::ConnectOptions::with_user_and_password(
                        "test".into(),
                        self.password.clone(),
                    )
                    .ignore_discovered_servers();
                    if let Ok(client) = options.connect(address.to_string()).await {
                        let actual = client.server_info().server_name;
                        if actual != expected {
                            return Err(format!("wrong server identity: {actual}"));
                        }
                        if child.try_wait().map_err(|e| e.to_string())?.is_some() {
                            return Err("child exited during readiness".into());
                        }
                        return Ok(client);
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|e| format!("readiness timeout: {e}"))?;
        result.map(|client| (self, client))
    }

    pub async fn connect(self) -> (Self, async_nats::Client) {
        let expected = self.name.clone();
        self.connect_as(&expected)
            .await
            .unwrap_or_else(|e| panic!("private NATS readiness: {e}"))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            match child.try_wait() {
                Ok(Some(_)) => {}
                Ok(None) => {
                    if let Err(error) = child.kill() {
                        eprintln!("private NATS child kill failed: {error}");
                    }
                }
                Err(error) => eprintln!("private NATS child status failed: {error}"),
            }
            if let Err(error) = child.wait() {
                eprintln!("private NATS child wait failed: {error}");
            }
        }
        if let Err(error) = std::fs::remove_dir_all(&self.dir) {
            eprintln!(
                "private NATS store cleanup failed for {}: {error}",
                self.dir.display()
            );
        }
    }
}

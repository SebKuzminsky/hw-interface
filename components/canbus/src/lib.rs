pub struct CanBus {
    /// These are the public PubSubChannels that other components can subscribe to.
    pub raw_can_messages: pubsub_channel::PubSubChannel<socketcan::frame::CanAnyFrame>,
}

impl CanBus {
    pub fn new(
        socketcan_interface: &str,
    ) -> Result<std::sync::Arc<std::sync::Mutex<Self>>, anyhow::Error> {
        let frontend = std::sync::Arc::new(std::sync::Mutex::new(Self {
            raw_can_messages: pubsub_channel::PubSubChannel::<socketcan::frame::CanAnyFrame>::new(),
        }));

        let backend = CanBusBackend {
            _socketcan_interface: socketcan_interface.to_string(),
            can_socket: socketcan::async_std::CanFdSocket::open(socketcan_interface)?,
            frontend: frontend.clone(),
        };
        backend.spawn();

        Ok(frontend)
    }
}

pub struct CanBusBackend {
    _socketcan_interface: String,
    can_socket: socketcan::async_std::CanFdSocket,
    frontend: std::sync::Arc<std::sync::Mutex<CanBus>>,
}

impl CanBusBackend {
    fn spawn(self) {
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    Ok(raw_can_msg) = self.can_socket.read_frame() => {
                        // println!("{} got msg {:#?}", self._socketcan_interface, raw_can_msg);
                        let locked_frontend = self.frontend.lock().unwrap();
                        locked_frontend.raw_can_messages.send(&raw_can_msg);
                    }
                }
            }
        });
    }
}

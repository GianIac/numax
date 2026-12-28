use super::HostState;
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{Instant, timeout_at};
use wasmtime::{Caller, Linker, Store, TypedFunc};

pub const REQUEST_BODY: usize = 1 << 20;
pub const RESPONSE_BODY: usize = 4 << 20;
pub const HEADER_BYTES: usize = 16384;
pub const HEADER_COUNT: usize = 100;
pub const QUEUE: usize = 64;
const RESPONSE_SPACE: usize = RESPONSE_BODY + HEADER_BYTES + HEADER_COUNT * 4 + 9;
const REQUEST_HEAD: usize = 32 + 8192 + HEADER_BYTES + HEADER_COUNT * 4 + 15;

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, Vec<u8>)>,
    pub body: Vec<u8>,
}

fn field<'a>(input: &mut &'a [u8], limit: usize) -> Option<&'a [u8]> {
    let len = u32::from_le_bytes(input.split_off(..4)?.try_into().ok()?) as usize;
    if len > limit {
        return None;
    }
    input.split_off(..len)
}

pub fn connection_field(name: &str) -> bool {
    matches!(
        name,
        "content-length"
            | "transfer-encoding"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "te"
            | "trailer"
            | "upgrade"
    )
}

fn decode(mut input: &[u8]) -> Option<Response> {
    if input.split_off_first()? != &1 {
        return None;
    }
    let status = u16::from_le_bytes(input.split_off(..2)?.try_into().ok()?);
    let count = u16::from_le_bytes(input.split_off(..2)?.try_into().ok()?) as usize;
    if !(200..=599).contains(&status) || count > HEADER_COUNT {
        return None;
    }
    let mut headers = Vec::with_capacity(count);
    let mut remaining = HEADER_BYTES;
    for _ in 0..count {
        let name = field(&mut input, remaining)?;
        let value = field(&mut input, remaining)?;
        remaining = remaining.checked_sub(name.len() + value.len() + 4)?;
        if name.is_empty()
            || !name
                .iter()
                .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(byte))
            || value
                .iter()
                .any(|byte| (*byte < 32 && *byte != 9) || *byte == 127)
        {
            return None;
        }
        let name = std::str::from_utf8(name).ok()?.to_ascii_lowercase();
        if connection_field(&name) {
            return None;
        }
        headers.push((name, value.to_vec()));
    }
    let body = field(&mut input, RESPONSE_BODY)?;
    if !input.is_empty() || (matches!(status, 204 | 205 | 304) && !body.is_empty()) {
        return None;
    }
    Some(Response {
        status,
        headers,
        body: body.to_vec(),
    })
}

#[derive(Default)]
pub(crate) enum Submission {
    #[default]
    Inactive,
    Waiting,
    Invalid,
    Ready(Response),
}

pub(super) fn register(linker: &mut Linker<HostState>) -> anyhow::Result<()> {
    linker.func_wrap(
        "nx",
        "http_respond",
        |mut caller: Caller<'_, HostState>, ptr: u32, len: u32| -> i32 {
            let state = &mut caller.data_mut().http_response;
            if matches!(state, Submission::Inactive) {
                return -3;
            }
            if !matches!(
                std::mem::replace(state, Submission::Invalid),
                Submission::Waiting
            ) || len as usize > RESPONSE_SPACE
            {
                return -3;
            }
            let Some(memory) = caller
                .get_export("memory")
                .and_then(|export| export.into_memory())
            else {
                return -3;
            };
            let Some(response) = memory
                .data(&caller)
                .get(ptr as usize..)
                .and_then(|tail| tail.get(..len as usize))
                .and_then(decode)
            else {
                return -3;
            };
            caller.data_mut().http_response = Submission::Ready(response);
            0
        },
    )?;
    Ok(())
}

#[derive(Clone)]
pub struct Dispatcher {
    target: Arc<Mutex<Option<Arc<mpsc::Sender<Job>>>>>,
    slots: Arc<Semaphore>,
    requests: Arc<Semaphore>,
    responses: Arc<Semaphore>,
}

pub struct Admission {
    dispatcher: Dispatcher,
    target: Arc<mpsc::Sender<Job>>,
    slot: OwnedSemaphorePermit,
    memory: OwnedSemaphorePermit,
    bytes: Vec<u8>,
    body_offset: usize,
    deadline: Instant,
}

pub struct Reply {
    pub response: Response,
    _memory: OwnedSemaphorePermit,
}

pub(super) struct Job {
    dispatcher: Dispatcher,
    target: Arc<mpsc::Sender<Job>>,
    bytes: Vec<u8>,
    slot: OwnedSemaphorePermit,
    _memory: OwnedSemaphorePermit,
    deadline: Instant,
    responses: Arc<Semaphore>,
    reply: oneshot::Sender<Result<Reply, u16>>,
}

impl Dispatcher {
    pub(super) fn channel() -> (Self, mpsc::Receiver<Job>) {
        let response_pool = RESPONSE_SPACE * 2;
        let dispatcher = Self {
            target: Arc::default(),
            slots: Arc::new(Semaphore::new(QUEUE)),
            requests: Arc::new(Semaphore::new((32 << 20) - response_pool)),
            responses: Arc::new(Semaphore::new(response_pool)),
        };
        let (sender, receiver) = mpsc::channel(QUEUE);
        dispatcher.resume(sender);
        (dispatcher, receiver)
    }

    pub(super) fn pause(&self) -> Option<mpsc::Sender<Job>> {
        self.target
            .lock()
            .expect("HTTP dispatcher poisoned")
            .take()
            .map(|target| (*target).clone())
    }

    pub(super) fn resume(&self, sender: mpsc::Sender<Job>) {
        *self.target.lock().expect("HTTP dispatcher poisoned") = Some(Arc::new(sender));
    }

    pub(super) fn discard_paused(&self, requests: &mut mpsc::Receiver<Job>) {
        let target = self.target.lock().expect("HTTP dispatcher poisoned");
        if target.is_none() {
            while requests.try_recv().is_ok() {}
        }
    }

    fn current(&self, target: &Arc<mpsc::Sender<Job>>) -> bool {
        self.target
            .lock()
            .expect("HTTP dispatcher poisoned")
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, target))
    }

    pub fn admit(
        &self,
        method: &str,
        target: &str,
        headers: &[(&str, &[u8])],
        deadline: Instant,
    ) -> Result<Admission, u16> {
        let sender = self
            .target
            .lock()
            .expect("HTTP dispatcher poisoned")
            .clone()
            .filter(|sender| !sender.is_closed())
            .ok_or(503u16)?;
        if method.len() > 32 {
            return Err(400);
        }
        if target.len() > 8192 {
            return Err(414);
        }
        if headers.len() > HEADER_COUNT {
            return Err(431);
        }
        let slot = self.slots.clone().try_acquire_owned().map_err(|_| 503u16)?;
        let memory = self
            .requests
            .clone()
            .try_acquire_many_owned(REQUEST_HEAD as u32)
            .map_err(|_| 503u16)?;
        let mut bytes = Vec::with_capacity(REQUEST_HEAD);
        bytes.push(1);
        fn push(bytes: &mut Vec<u8>, field: &[u8]) {
            bytes.extend((field.len() as u32).to_le_bytes());
            bytes.extend_from_slice(field);
        }
        push(&mut bytes, method.as_bytes());
        push(&mut bytes, target.as_bytes());
        bytes.extend((headers.len() as u16).to_le_bytes());
        let mut remaining = HEADER_BYTES;
        for (name, value) in headers {
            remaining = remaining
                .checked_sub(name.len() + value.len() + 4)
                .ok_or(431u16)?;
            push(&mut bytes, name.as_bytes());
            push(&mut bytes, value);
        }
        bytes.extend([0; 4]);
        let body_offset = bytes.len();
        Ok(Admission {
            dispatcher: self.clone(),
            target: sender,
            slot,
            memory,
            bytes,
            body_offset,
            deadline,
        })
    }
}

impl Admission {
    pub fn append(&mut self, chunk: &[u8]) -> Result<(), u16> {
        if chunk.len() > REQUEST_BODY - (self.bytes.len() - self.body_offset) {
            return Err(413);
        }
        let required = self.bytes.len() + chunk.len();
        if required > self.bytes.capacity() {
            let capacity = required
                .next_power_of_two()
                .min(REQUEST_HEAD + REQUEST_BODY);
            let permit = self
                .dispatcher
                .requests
                .clone()
                .try_acquire_many_owned(capacity as u32)
                .map_err(|_| 503u16)?;
            self.bytes.reserve_exact(capacity - self.bytes.len());
            self.memory = permit;
        }
        self.bytes.extend_from_slice(chunk);
        Ok(())
    }

    pub async fn dispatch(mut self) -> Result<Reply, u16> {
        let len = (self.bytes.len() - self.body_offset) as u32;
        self.bytes[self.body_offset - 4..self.body_offset].copy_from_slice(&len.to_le_bytes());
        let (reply, result) = oneshot::channel();
        {
            let target = self
                .dispatcher
                .target
                .lock()
                .expect("HTTP dispatcher poisoned");
            if !target
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &self.target))
            {
                return Err(503);
            }
            self.target
                .try_send(Job {
                    dispatcher: self.dispatcher.clone(),
                    target: self.target.clone(),
                    bytes: self.bytes,
                    slot: self.slot,
                    _memory: self.memory,
                    deadline: self.deadline,
                    responses: self.dispatcher.responses.clone(),
                    reply,
                })
                .map_err(|_| 503u16)?;
        }
        tracing::debug!(
            depth = QUEUE - self.target.capacity(),
            "HTTP request queued"
        );
        timeout_at(self.deadline, result)
            .await
            .map_err(|_| 504u16)?
            .unwrap_or(Err(503))
    }
}

impl Job {
    pub(super) async fn invoke(
        self,
        function: TypedFunc<u32, ()>,
        store: &mut Store<HostState>,
    ) -> anyhow::Result<()> {
        drop(self.slot);
        if !self.dispatcher.current(&self.target) {
            let _ = self.reply.send(Err(503));
            return Ok(());
        }
        if self.reply.is_closed() || Instant::now() >= self.deadline {
            let _ = self.reply.send(Err(504));
            return Ok(());
        }
        let Ok(mut memory) = self.responses.try_acquire_many_owned(RESPONSE_SPACE as u32) else {
            let _ = self.reply.send(Err(503));
            return Ok(());
        };
        let len = self.bytes.len() as u32;
        store.data_mut().callback_bytes = Some(self.bytes);
        store.data_mut().http_response = Submission::Waiting;
        let deadline = self
            .deadline
            .min(Instant::now() + std::time::Duration::from_secs(1));
        let result = timeout_at(deadline, function.call_async(&mut *store, len)).await;
        store.data_mut().callback_bytes = None;
        let submission = std::mem::take(&mut store.data_mut().http_response);
        let response = match result {
            Ok(Ok(())) => match submission {
                Submission::Ready(response) => {
                    drop(memory.split(RESPONSE_BODY - response.body.len()));
                    Ok(Reply {
                        response,
                        _memory: memory,
                    })
                }
                _ => Err(502),
            },
            Ok(Err(_)) => Err(500),
            Err(_) => Err(504),
        };
        let fatal = matches!(response, Err(500 | 504));
        tracing::debug!(
            status = response
                .as_ref()
                .map_or_else(|code| *code, |reply| reply.response.status),
            "HTTP callback completed"
        );
        let _ = self.reply.send(response);
        anyhow::ensure!(!fatal, "on_request trapped or timed out");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reload_does_not_transfer_old_admissions() {
        let (dispatcher, mut old) = Dispatcher::channel();
        let admit = || {
            dispatcher.admit(
                "GET",
                "/",
                &[],
                Instant::now() + std::time::Duration::from_secs(5),
            )
        };
        let reading = admit().unwrap();
        let mut queued = Box::pin(admit().unwrap().dispatch());
        assert!(
            queued
                .as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
        dispatcher.pause().unwrap();
        assert!(matches!(admit(), Err(503)));
        assert!(old.try_recv().is_ok());
        let (sender, mut new) = mpsc::channel(QUEUE);
        dispatcher.resume(sender);
        assert!(matches!(reading.dispatch().await, Err(503)));
        assert!(matches!(queued.await, Err(503)));
        assert!(new.try_recv().is_err());
        assert!(admit().is_ok());
    }

    #[test]
    fn http_capacity_is_recovered() {
        let (guest, _receiver) = Dispatcher::channel();
        let admit = || guest.admit("POST", "/", &[], Instant::now());
        let mut waiting = Vec::new();
        let chunk = vec![0; REQUEST_BODY];
        loop {
            let mut request = admit().unwrap();
            if let Err(code) = request.append(&chunk) {
                assert_eq!(code, 503);
                break;
            }
            assert_eq!(request.append(&[0]), Err(413));
            waiting.push(request);
        }
        assert!(!waiting.is_empty() && waiting.len() < QUEUE);
        drop(waiting);
        admit().unwrap().append(&chunk).unwrap();
        let value = vec![0; HEADER_BYTES - 5];
        assert!(
            guest
                .admit("GET", "/", &[("x", &value)], Instant::now())
                .is_ok()
        );
        assert!(matches!(
            guest.admit("GET", "/", &[("xx", &value)], Instant::now()),
            Err(431)
        ));
    }

    #[test]
    fn http_response_limits_and_framing() {
        let mut bytes = vec![1, 200, 0, 0, 0];
        bytes.extend((RESPONSE_BODY as u32).to_le_bytes());
        bytes.resize(9 + RESPONSE_BODY, 255);
        assert_eq!(decode(&bytes).unwrap().body.len(), RESPONSE_BODY);
        bytes.push(0);
        bytes[5..9].copy_from_slice(&((RESPONSE_BODY + 1) as u32).to_le_bytes());
        assert!(decode(&bytes).is_none());
        for (name, value, valid) in [
            ("x", vec![32; HEADER_BYTES - 5], true),
            ("x", vec![32; HEADER_BYTES - 4], false),
            ("Content-Length", vec![48], false),
            ("x", vec![13], false),
        ] {
            let mut bytes = vec![1, 200, 0, 1, 0];
            for field in [name.as_bytes(), &value, &[]] {
                bytes.extend((field.len() as u32).to_le_bytes());
                bytes.extend(field);
            }
            assert_eq!(decode(&bytes).is_some(), valid);
        }
    }

    #[test]
    fn http_response_frame() {
        let bytes = b"\x01\xc8\0\0\0\x02\0\0\0OK";
        for end in 0..bytes.len() {
            assert!(decode(&bytes[..end]).is_none());
        }
        assert_eq!(decode(bytes).unwrap().body, b"OK");
        assert!(decode(&[bytes.as_slice(), &[0]].concat()).is_none());
        assert!(decode(b"\x01\xc8\0\0\0\xff\xff\xff\xff").is_none());
    }
}

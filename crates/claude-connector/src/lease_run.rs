//! Runs a command with a lent subscription token delivered on descriptor 3
//! (`CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR=3`).
//!
//! Connects to the connector's lease socket, requests a lease, receives the
//! grant frame and the pipe read descriptor via `SCM_RIGHTS`, spawns the child
//! with the descriptor placed at fd 3, drops the parent's copy of the pipe,
//! holds the unix socket open until the child exits, and returns the child's
//! exit status. Never reads the token bytes or writes them (or any path or
//! refusal detail) to the environment, argv, or stderr.

use std::io::{self, ErrorKind, Write};
use std::mem::{size_of, zeroed};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, ExitStatus};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::launch::{TOKEN_FD, TOKEN_FD_VAR};
use crate::lease::{
    LeaseMessage, LeaseRefusalKind, LeaseRequest, MAX_LEASE_FRAME_BYTES, decode_frame, encode_frame,
};
use crate::process::place_fd;

/// Default lease lifetime requested when `--ttl-secs` is omitted (59 minutes).
pub const DEFAULT_TTL_SECS: u64 = 3_540;

/// Timeout applied to the initial request write and grant frame read.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(30);

/// Arguments for [`lease_run`].
#[derive(Debug, Clone)]
pub struct LeaseRunArgs {
    pub socket: PathBuf,
    pub ttl: Duration,
    pub program: String,
    pub args: Vec<String>,
}

/// Failures from requesting a lease or launching the child; never echoes
/// input paths, program names, token bytes, or lender refusal detail text.
#[derive(Debug, thiserror::Error)]
pub enum LeaseRunError {
    #[error("the lease ttl is invalid")]
    Ttl,
    #[error("the system clock could not be read")]
    Clock,
    #[error("the lease program is missing")]
    Program,
    #[error("the lease socket connection failed: {0}")]
    Connect(ErrorKind),
    #[error("the lease request could not be sent: {0}")]
    Send(ErrorKind),
    #[error("the lease reply could not be read: {0}")]
    Receive(ErrorKind),
    #[error("the lease reply frame is malformed")]
    Frame,
    #[error("the lease grant did not carry exactly one token descriptor")]
    UnexpectedFds,
    #[error("the lease request was refused: {0:?}")]
    Refused(LeaseRefusalKind),
    #[error("the leased command could not be spawned: {0}")]
    Spawn(ErrorKind),
    #[error("waiting on the leased command failed: {0}")]
    Wait(ErrorKind),
}

/// Requests a credential lease over `args.socket`, spawns `args.program` with
/// `args.args` and the token pipe placed at [`TOKEN_FD`] (`TOKEN_FD_VAR=3`),
/// holds the socket open until the child exits, and returns the child's status.
pub fn lease_run(args: &LeaseRunArgs) -> Result<ExitStatus, LeaseRunError> {
    if args.program.is_empty() {
        return Err(LeaseRunError::Program);
    }
    let ttl_ms = u64::try_from(args.ttl.as_millis())
        .ok()
        .filter(|ms| *ms > 0)
        .ok_or(LeaseRunError::Ttl)?;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| LeaseRunError::Clock)
        .and_then(|elapsed| u64::try_from(elapsed.as_millis()).map_err(|_| LeaseRunError::Clock))?;
    let expires_at_unix_ms = now_ms.checked_add(ttl_ms).ok_or(LeaseRunError::Ttl)?;

    let mut stream =
        UnixStream::connect(&args.socket).map_err(|error| LeaseRunError::Connect(error.kind()))?;
    stream
        .set_write_timeout(Some(SOCKET_TIMEOUT))
        .map_err(|error| LeaseRunError::Send(error.kind()))?;
    stream
        .set_read_timeout(Some(SOCKET_TIMEOUT))
        .map_err(|error| LeaseRunError::Receive(error.kind()))?;

    let request = encode_frame(&LeaseMessage::ClaudeLeaseRequest(LeaseRequest {
        expires_at_unix_ms,
    }));
    stream
        .write_all(&request)
        .map_err(|error| LeaseRunError::Send(error.kind()))?;

    let (frame, fds) = recv_frame_with_fds(&stream)?;
    let message = decode_frame(&frame).ok_or(LeaseRunError::Frame)?;
    match message {
        LeaseMessage::ClaudeLeaseRefusal(refusal) => Err(LeaseRunError::Refused(refusal.kind)),
        LeaseMessage::ClaudeLeaseGrant(_) => {
            if fds.len() != 1 {
                return Err(LeaseRunError::UnexpectedFds);
            }
            let token_fd = fds.into_iter().next().ok_or(LeaseRunError::UnexpectedFds)?;
            spawn_and_hold(stream, token_fd, &args.program, &args.args)
        }
        _ => Err(LeaseRunError::Frame),
    }
}

fn spawn_and_hold(
    stream: UnixStream,
    token_fd: OwnedFd,
    program: &str,
    args: &[String],
) -> Result<ExitStatus, LeaseRunError> {
    let mut command = Command::new(program);
    command.args(args).env(TOKEN_FD_VAR, TOKEN_FD.to_string());
    let source = token_fd.as_raw_fd();
    // SAFETY: `place_fd` calls only async-signal-safe `dup2` and `fcntl`.
    unsafe {
        command.pre_exec(move || place_fd(source, TOKEN_FD));
    }
    let mut child = command
        .spawn()
        .map_err(|error| LeaseRunError::Spawn(error.kind()))?;
    drop(token_fd);
    let status = child
        .wait()
        .map_err(|error| LeaseRunError::Wait(error.kind()))?;
    drop(stream);
    Ok(status)
}

fn recv_frame_with_fds(stream: &UnixStream) -> Result<(Vec<u8>, Vec<OwnedFd>), LeaseRunError> {
    let mut frame = Vec::new();
    let mut fds = Vec::new();
    let mut expected_total: Option<usize> = None;
    let mut chunk = vec![0_u8; 4 + MAX_LEASE_FRAME_BYTES + 1];

    loop {
        let read_cap = match expected_total {
            None => chunk.len(),
            Some(total) => (total - frame.len()) + 1,
        };
        let (received, mut chunk_fds) = recv_chunk(stream, &mut chunk[..read_cap])?;
        fds.append(&mut chunk_fds);
        if received == 0 {
            return Err(LeaseRunError::Frame);
        }
        frame.extend_from_slice(&chunk[..received]);
        if expected_total.is_none() && frame.len() >= 4 {
            let len = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]) as usize;
            if len == 0 || len > MAX_LEASE_FRAME_BYTES {
                return Err(LeaseRunError::Frame);
            }
            expected_total = Some(4 + len);
        }
        if let Some(total) = expected_total {
            if frame.len() > total {
                return Err(LeaseRunError::Frame);
            }
            if frame.len() == total {
                return Ok((frame, fds));
            }
        }
    }
}

fn recv_chunk(stream: &UnixStream, buf: &mut [u8]) -> Result<(usize, Vec<OwnedFd>), LeaseRunError> {
    const MAX_CMSG_FDS: usize = 16;
    // SAFETY: `CMSG_SPACE` is a pure size computation.
    let space = unsafe { libc::CMSG_SPACE((MAX_CMSG_FDS * size_of::<RawFd>()) as u32) } as usize;
    let mut control = vec![0_u64; space.div_ceil(size_of::<u64>())];
    let mut vector = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    // SAFETY: `buf` and `control` outlive `recvmsg`; `msg_controllen` matches the
    // byte length of `control`; descriptors received via `SCM_RIGHTS` with
    // `MSG_CMSG_CLOEXEC` are newly installed in this process and owned nowhere else.
    unsafe {
        let mut message: libc::msghdr = zeroed();
        message.msg_iov = &mut vector;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = (control.len() * size_of::<u64>()) as _;
        let received = loop {
            let n = libc::recvmsg(stream.as_raw_fd(), &mut message, libc::MSG_CMSG_CLOEXEC);
            if n >= 0 || io::Error::last_os_error().kind() != ErrorKind::Interrupted {
                break n;
            }
        };
        if received < 0 {
            return Err(LeaseRunError::Receive(io::Error::last_os_error().kind()));
        }
        let mut fds = Vec::new();
        let mut header = libc::CMSG_FIRSTHDR(&message);
        while !header.is_null() {
            if (*header).cmsg_level == libc::SOL_SOCKET && (*header).cmsg_type == libc::SCM_RIGHTS {
                let cmsg_len = (*header).cmsg_len as usize;
                let base = libc::CMSG_LEN(0) as usize;
                if cmsg_len >= base {
                    let data = libc::CMSG_DATA(header).cast::<RawFd>();
                    for index in 0..(cmsg_len - base) / size_of::<RawFd>() {
                        fds.push(OwnedFd::from_raw_fd(data.add(index).read_unaligned()));
                    }
                }
            }
            header = libc::CMSG_NXTHDR(&message, header);
        }
        if (message.msg_flags & libc::MSG_CTRUNC) != 0 {
            return Err(LeaseRunError::UnexpectedFds);
        }
        Ok((received as usize, fds))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::{LeaseGranted, LeaseRefused};

    fn roundtrip_bytes(bytes: &[u8]) -> Result<(Vec<u8>, Vec<OwnedFd>), LeaseRunError> {
        let (rx, mut tx) = UnixStream::pair().unwrap();
        let data = bytes.to_vec();
        let writer = std::thread::spawn(move || {
            let _ = tx.write_all(&data);
            drop(tx);
        });
        let result = recv_frame_with_fds(&rx);
        writer.join().unwrap();
        result
    }

    #[test]
    fn zero_ttl_is_rejected_before_connecting() {
        let args = LeaseRunArgs {
            socket: PathBuf::from("/nonexistent/lease.sock"),
            ttl: Duration::ZERO,
            program: "/bin/true".to_string(),
            args: vec![],
        };
        assert!(matches!(lease_run(&args), Err(LeaseRunError::Ttl)));
    }

    #[test]
    fn recv_rejects_zero_over_bound_truncated_and_trailing_frames() {
        assert!(matches!(roundtrip_bytes(&[]), Err(LeaseRunError::Frame)));
        assert!(matches!(
            roundtrip_bytes(&[0, 0, 0, 0]),
            Err(LeaseRunError::Frame)
        ));
        let over = (MAX_LEASE_FRAME_BYTES as u32 + 1).to_be_bytes();
        assert!(matches!(roundtrip_bytes(&over), Err(LeaseRunError::Frame)));

        let valid = encode_frame(&LeaseMessage::ClaudeLeaseRefusal(LeaseRefused {
            kind: LeaseRefusalKind::Busy,
            detail: "busy".to_string(),
        }));
        assert!(matches!(
            roundtrip_bytes(&valid[..valid.len() - 1]),
            Err(LeaseRunError::Frame)
        ));
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(matches!(
            roundtrip_bytes(&trailing),
            Err(LeaseRunError::Frame)
        ));
        let (read, fds) = roundtrip_bytes(&valid).unwrap();
        assert_eq!(read, valid);
        assert!(fds.is_empty());

        // Exact MAX_LEASE_FRAME_BYTES body must be accepted.
        let probe = encode_frame(&LeaseMessage::ClaudeLeaseRefusal(LeaseRefused {
            kind: LeaseRefusalKind::Busy,
            detail: "x".repeat(300),
        }));
        let overhead = probe.len() - 4 - 300;
        let max_frame = encode_frame(&LeaseMessage::ClaudeLeaseRefusal(LeaseRefused {
            kind: LeaseRefusalKind::Busy,
            detail: "x".repeat(MAX_LEASE_FRAME_BYTES - overhead),
        }));
        assert_eq!(max_frame.len(), 4 + MAX_LEASE_FRAME_BYTES);
        let (read_max, _) = roundtrip_bytes(&max_frame).unwrap();
        assert_eq!(read_max, max_frame);
    }

    #[test]
    fn recv_handles_chunked_header_and_body_and_catches_chunked_trailing() {
        let valid = encode_frame(&LeaseMessage::ClaudeLeaseRefusal(LeaseRefused {
            kind: LeaseRefusalKind::Busy,
            detail: "chunked-frame-payload".to_string(),
        }));
        let (rx, mut tx) = UnixStream::pair().unwrap();
        let expected = valid.clone();
        let writer = std::thread::spawn(move || {
            tx.write_all(&expected[..2]).unwrap();
            std::thread::sleep(Duration::from_millis(10));
            tx.write_all(&expected[2..expected.len() - 1]).unwrap();
            std::thread::sleep(Duration::from_millis(10));
            tx.write_all(&expected[expected.len() - 1..]).unwrap();
        });
        let (read, fds) = recv_frame_with_fds(&rx).unwrap();
        assert_eq!(read, valid);
        assert!(fds.is_empty());
        writer.join().unwrap();

        let (rx2, mut tx2) = UnixStream::pair().unwrap();
        let mut with_trailing = valid.clone();
        with_trailing.push(0xaa);
        let writer2 = std::thread::spawn(move || {
            tx2.write_all(&with_trailing[..2]).unwrap();
            std::thread::sleep(Duration::from_millis(10));
            tx2.write_all(&with_trailing[2..]).unwrap();
        });
        assert!(matches!(
            recv_frame_with_fds(&rx2),
            Err(LeaseRunError::Frame)
        ));
        writer2.join().unwrap();
    }

    #[test]
    fn grant_without_fd_is_rejected_and_refusal_never_echoes_detail() {
        let dir = std::env::temp_dir().join(format!("lease-run-unit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let socket = dir.join("lease.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0_u8; 256];
            let _ = io::Read::read(&mut stream, &mut buf);
            let grant = encode_frame(&LeaseMessage::ClaudeLeaseGrant(LeaseGranted {
                lease_id: "lease:1".to_string(),
                plan_quota: vec![],
            }));
            stream.write_all(&grant).unwrap();

            let (mut stream, _) = listener.accept().unwrap();
            let _ = io::Read::read(&mut stream, &mut buf);
            let refusal = encode_frame(&LeaseMessage::ClaudeLeaseRefusal(LeaseRefused {
                kind: LeaseRefusalKind::ProviderRejected,
                detail: "CANARY-DETAIL-SECRET".to_string(),
            }));
            stream.write_all(&refusal).unwrap();
        });

        let args = LeaseRunArgs {
            socket: socket.clone(),
            ttl: Duration::from_secs(DEFAULT_TTL_SECS),
            program: "/bin/true".to_string(),
            args: vec![],
        };
        assert!(matches!(
            lease_run(&args),
            Err(LeaseRunError::UnexpectedFds)
        ));
        let err = lease_run(&args).unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(matches!(
            err,
            LeaseRunError::Refused(LeaseRefusalKind::ProviderRejected)
        ));
        assert!(!text.contains("CANARY-DETAIL-SECRET"), "{text}");

        server.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

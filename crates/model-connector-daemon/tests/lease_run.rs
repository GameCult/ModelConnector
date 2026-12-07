//! Integration tests for `model-connector lease run`.
#![cfg(target_os = "linux")]

use std::io::{self, Read, Write};
use std::mem::{size_of, zeroed};
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::process::Command;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use model_connector_daemon::{
    LeaseGranted, LeaseMessage, LeaseRefusalKind, LeaseRefused, MAX_LEASE_FRAME_BYTES,
    decode_frame, encode_frame,
};

static SEQUENCE: AtomicUsize = AtomicUsize::new(0);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "claude-lease-run-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn read_request_frame(stream: &mut UnixStream) -> LeaseMessage {
    let mut len_buf = [0_u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    assert!(len > 0 && len <= MAX_LEASE_FRAME_BYTES);
    let mut body = vec![0_u8; len];
    stream.read_exact(&mut body).unwrap();
    let mut whole = Vec::with_capacity(4 + len);
    whole.extend_from_slice(&len_buf);
    whole.extend_from_slice(&body);
    decode_frame(&whole).unwrap()
}

fn send_with_fd(stream: &UnixStream, frame: &[u8], fd: RawFd) -> io::Result<()> {
    let fd_size = size_of::<RawFd>() as u32;
    // SAFETY: `CMSG_SPACE` is a pure size computation.
    let space = unsafe { libc::CMSG_SPACE(fd_size) } as usize;
    let mut control = vec![0_u64; space.div_ceil(size_of::<u64>())];
    let mut vector = libc::iovec {
        iov_base: frame.as_ptr().cast_mut().cast(),
        iov_len: frame.len(),
    };
    // SAFETY: buffers outlive `sendmsg` and `control` is sized for one fd.
    let sent = unsafe {
        let mut message: libc::msghdr = zeroed();
        message.msg_iov = &mut vector;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = space as _;
        let header = libc::CMSG_FIRSTHDR(&message);
        (*header).cmsg_level = libc::SOL_SOCKET;
        (*header).cmsg_type = libc::SCM_RIGHTS;
        (*header).cmsg_len = libc::CMSG_LEN(fd_size) as _;
        ptr::copy_nonoverlapping(
            ptr::from_ref(&fd).cast::<u8>(),
            libc::CMSG_DATA(header),
            size_of::<RawFd>(),
        );
        libc::sendmsg(stream.as_raw_fd(), &message, libc::MSG_NOSIGNAL)
    };
    let Ok(sent) = usize::try_from(sent) else {
        return Err(io::Error::last_os_error());
    };
    let mut stream = stream;
    stream.write_all(&frame[sent..])
}

#[test]
fn fake_lender_fd3_status_and_socket_hold() {
    const TOKEN: &str = "sk-canary-lease-run-88f1c";
    let scratch = Scratch::new();
    let socket = scratch.path("lease.sock");
    let listener = UnixListener::bind(&socket).unwrap();

    let started_flag = scratch.path("child.started");
    let release_flag = scratch.path("lender.checked");
    let token_seen = scratch.path("child.token");
    let eof_seen = Arc::new(AtomicBool::new(false));
    let eof_seen_lender = eof_seen.clone();

    let lender = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let req = read_request_frame(&mut stream);
        assert!(matches!(req, LeaseMessage::ClaudeLeaseRequest(_)));

        let (read_end, mut write_end) = std::io::pipe().unwrap();
        write_end.write_all(TOKEN.as_bytes()).unwrap();
        drop(write_end);

        let frame = encode_frame(&LeaseMessage::ClaudeLeaseGrant(LeaseGranted {
            lease_id: "lease:test-run".to_string(),
            plan_quota: vec![],
        }));
        send_with_fd(&stream, &frame, read_end.as_raw_fd()).unwrap();
        drop(read_end);

        let mut buf = [0_u8; 16];
        loop {
            match stream.read(&mut buf) {
                Ok(0) | Err(_) => {
                    eof_seen_lender.store(true, Ordering::Release);
                    break;
                }
                Ok(_) => {}
            }
        }
    });

    // Child reads fd 3, checks env/cmdline do not hold the token, signals startup,
    // waits for the test thread to assert the lender socket is still open, and exits 42.
    let script = format!(
        r#"set -eu
test "${{CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR:-}}" = "3"
tok=$(cat <&3)
printf '%s' "$tok" > "{token_seen}"
if env | grep -qF "{TOKEN}"; then exit 91; fi
if tr '\0' '\n' < /proc/self/cmdline | grep -qF "{TOKEN}"; then exit 92; fi
: > "{started_flag}"
i=0
while [ ! -e "{release_flag}" ]; do
  i=$((i + 1))
  if [ "$i" -gt 200 ]; then exit 93; fi
  sleep 0.05
done
exit 42
"#,
        token_seen = token_seen.display(),
        started_flag = started_flag.display(),
        release_flag = release_flag.display(),
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_model-connector"))
        .args([
            "lease",
            "run",
            "--socket",
            socket.to_str().unwrap(),
            "--",
            "/bin/sh",
            "-c",
            &script,
        ])
        .env("KEEP_INHERITED", "yes")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(10);
    while !started_flag.exists() {
        if let Some(status) = child.try_wait().unwrap() {
            let _ = UnixStream::connect(&socket);
            panic!("leased child exited early before starting: {status:?}");
        }
        assert!(Instant::now() < deadline, "leased child never started");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        !eof_seen.load(Ordering::Acquire),
        "lender saw EOF while leased child was still running"
    );
    std::fs::write(&release_flag, b"ok").unwrap();

    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.code(), Some(42), "{output:?}");
    assert_eq!(std::fs::read_to_string(&token_seen).unwrap(), TOKEN);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains(TOKEN), "{stderr}");

    lender.join().unwrap();
    assert!(
        eof_seen.load(Ordering::Acquire),
        "lender did not see EOF after child exited"
    );
}

#[test]
fn refused_busy_and_unknown_caller_do_not_spawn() {
    const CANARY_DETAIL: &str = "CANARY-REFUSAL-DETAIL-7f3a";
    for kind in [LeaseRefusalKind::Busy, LeaseRefusalKind::UnknownCaller] {
        let scratch = Scratch::new();
        let socket = scratch.path("lease.sock");
        let spawned_marker = scratch.path("should-not-exist");
        let listener = UnixListener::bind(&socket).unwrap();
        let handled = Arc::new(AtomicBool::new(false));
        let handled_lender = handled.clone();

        let lender = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            if handled_lender.load(Ordering::Acquire) {
                return;
            }
            let req = read_request_frame(&mut stream);
            assert!(matches!(req, LeaseMessage::ClaudeLeaseRequest(_)));
            let frame = encode_frame(&LeaseMessage::ClaudeLeaseRefusal(LeaseRefused {
                kind,
                detail: CANARY_DETAIL.to_string(),
            }));
            stream.write_all(&frame).unwrap();
            handled_lender.store(true, Ordering::Release);
        });

        let output = Command::new(env!("CARGO_BIN_EXE_model-connector"))
            .args([
                "lease",
                "run",
                "--socket",
                socket.to_str().unwrap(),
                "--",
                "/bin/sh",
                "-c",
                &format!("touch '{}'", spawned_marker.display()),
            ])
            .output()
            .unwrap();

        if !handled.load(Ordering::Acquire) {
            handled.store(true, Ordering::Release);
            let _ = UnixStream::connect(&socket);
        }
        lender.join().unwrap();
        assert!(!output.status.success(), "{kind:?}: {output:?}");
        assert!(
            !spawned_marker.exists(),
            "{kind:?}: child spawned on refusal"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains(CANARY_DETAIL), "{kind:?}: {stderr}");
    }
}

#[test]
fn signal_exit_maps_to_128_plus_signal_and_bad_cli_args_fail() {
    let scratch = Scratch::new();
    let socket = scratch.path("lease.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let lender = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let req = read_request_frame(&mut stream);
        assert!(matches!(req, LeaseMessage::ClaudeLeaseRequest(_)));
        let (read_end, mut write_end) = std::io::pipe().unwrap();
        write_end.write_all(b"sk-signal-test").unwrap();
        drop(write_end);
        let frame = encode_frame(&LeaseMessage::ClaudeLeaseGrant(LeaseGranted {
            lease_id: "lease:signal".to_string(),
            plan_quota: vec![],
        }));
        send_with_fd(&stream, &frame, read_end.as_raw_fd()).unwrap();
        drop(read_end);
        let mut buf = [0_u8; 16];
        while matches!(stream.read(&mut buf), Ok(n) if n > 0) {}
    });

    let output = Command::new(env!("CARGO_BIN_EXE_model-connector"))
        .args([
            "lease",
            "run",
            "--socket",
            socket.to_str().unwrap(),
            "--",
            "/bin/sh",
            "-c",
            "kill -KILL $$",
        ])
        .output()
        .unwrap();
    lender.join().unwrap();
    assert_eq!(output.status.code(), Some(128 + 9), "{output:?}");

    let sock = socket.to_str().unwrap();
    for bad in [
        vec!["lease", "run", "--socket", sock],
        vec!["lease", "run", "--socket", sock, "--"],
        vec![
            "lease",
            "run",
            "--socket",
            sock,
            "--ttl-secs",
            "0",
            "--",
            "/bin/true",
        ],
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_model-connector"))
            .args(&bad)
            .output()
            .unwrap();
        assert!(!out.status.success(), "{bad:?}: {out:?}");
    }
}

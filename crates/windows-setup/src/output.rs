//! A grandchild can inherit stdout/stderr even if it never writes a byte. End each text
//! stream ourselves after the direct child finishes, instead of waiting for every writer.
use std::io::{self, PipeReader, PipeWriter, Read, Write as _};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::Duration;

pub(super) struct Output<T> {
    end: End,
    reader: Receiver<io::Result<T>>,
}

struct End(PipeWriter);

impl Drop for End {
    fn drop(&mut self) {
        // One atomic byte, ordered after the child's last write. This also wakes a blocked
        // reader on spawn failure, cancellation or timeout. A closed reader needs no wakeup.
        let _ = self.0.write_all(&[0]);
    }
}

pub(super) struct Text {
    pipe: PipeReader,
    ended: bool,
}

impl Read for Text {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.ended {
            return Ok(0);
        }
        let count = self.pipe.read(buffer)?;
        // Neither the UTF-8 setup protocol nor PowerShell's text output uses a NUL.
        if let Some(end) = buffer.split_at(count).0.iter().position(|&byte| byte == 0) {
            self.ended = true;
            return Ok(end);
        }
        Ok(count)
    }
}

impl<T: Send + 'static> Output<T> {
    pub(super) fn start(
        read: impl FnOnce(Text) -> io::Result<T> + Send + 'static,
    ) -> io::Result<(PipeWriter, Self)> {
        let (pipe, writer) = io::pipe()?;
        let end = End(writer.try_clone()?);
        let (send, reader) = mpsc::channel();
        thread::Builder::new().spawn(move || {
            let _ = send.send(read(Text { pipe, ended: false }));
        })?;
        Ok((writer, Self { end, reader }))
    }

    pub(super) fn finish(self) -> Result<T, String> {
        drop(self.end);
        self.reader
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| "Setup could not finish reading its output.")?
            .map_err(|err| format!("Cannot read setup output: {err}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_exit_preserves_tail_without_waiting_for_an_inherited_writer() -> Result<(), String> {
        let (mut writer, output) = Output::start(io::read_to_string).map_err(|e| e.to_string())?;
        writer
            .write_all(b"final partial line")
            .map_err(|e| e.to_string())?;
        assert_eq!(output.finish()?, "final partial line");
        drop(writer);
        Ok(())
    }
}

use afs_http::{ChunkDecoder, ChunkEvent, ParseError};

#[derive(Debug, Default, PartialEq)]
struct Decoded {
    data: Vec<u8>,
    chunks: Vec<(u64, Option<[u8; 32]>)>,
    trailers: Vec<(String, String)>,
    trailer_signature: Option<[u8; 32]>,
    done: bool,
    used: usize,
}

/// Feeds the input in pieces of `step` bytes, as a socket would.
fn decode(input: &[u8], step: usize) -> Result<Decoded, ParseError> {
    let (mut d, mut out, mut have) = (ChunkDecoder::new(), Decoded::default(), 0);
    loop {
        let (n, event) = d.step(&input[out.used..have])?;
        out.used += n;
        match event {
            ChunkEvent::NeedMore if have == input.len() => return Ok(out),
            ChunkEvent::NeedMore => have = (have + step).min(input.len()),
            ChunkEvent::Chunk { len, signature } => out.chunks.push((len, signature)),
            ChunkEvent::Data(b) => out.data.extend_from_slice(b),
            ChunkEvent::End {
                trailers,
                signature,
            } => {
                out.trailers = trailers;
                out.trailer_signature = signature;
                out.done = true;
                return Ok(out);
            }
        }
    }
}

#[test]
fn data_can_be_read_elsewhere() {
    let mut d = ChunkDecoder::new();
    assert_eq!(d.data_left(), 0);
    assert_eq!(d.step(b"5\r\nhello\r\n").unwrap().0, 3);
    assert_eq!(d.data_left(), 5);
    d.skip_data(2);
    assert_eq!(d.data_left(), 3);
    d.skip_data(3);
    let last = ChunkEvent::Chunk {
        len: 0,
        signature: None,
    };
    assert_eq!(d.step(b"\r\n0\r\n\r\n").unwrap(), (5, last));
}

#[test]
fn plain_http_chunks() {
    let input = b"5\r\nhello\r\nA;ext=1\r\n0123456789\r\n0\r\n\r\nNEXT";
    for step in 1..=input.len() {
        let d = decode(input, step).unwrap();
        assert_eq!(d.data, b"hello0123456789");
        assert_eq!(d.chunks, [(5, None), (10, None), (0, None)]);
        assert!(d.done && d.trailers.is_empty());
        assert_eq!(&input[d.used..], b"NEXT");
    }
}

#[test]
fn signed_chunks_with_trailer() {
    let sig = |c: char| c.to_string().repeat(64);
    let input = format!(
        "3;chunk-signature={}\r\nabc\r\n0;chunk-signature={}\r\n\
         x-amz-checksum-crc32c:sOO8/Q==\r\nx-amz-trailer-signature:{}\r\n\r\n",
        sig('a'),
        sig('b'),
        sig('c')
    );
    for step in [1, 7, input.len()] {
        let d = decode(input.as_bytes(), step).unwrap();
        assert_eq!(d.data, b"abc");
        assert_eq!(d.chunks, [(3, Some([0xaa; 32])), (0, Some([0xbb; 32]))]);
        let want = ("x-amz-checksum-crc32c".into(), "sOO8/Q==".into());
        assert_eq!(d.trailers, [want]);
        assert_eq!(d.trailer_signature, Some([0xcc; 32]));
        assert_eq!(d.used, input.len());
    }
}

#[test]
fn refuses_malformed_framing() {
    let long_line = format!("5;{}\r\nhello\r\n", "x".repeat(1100));
    let long_trailer = format!("0\r\na:{}\r\n\r\n", "x".repeat(9000));
    for input in [
        "\r\nhello",
        "g\r\n",
        "-1\r\n",
        "+5\r\nhello\r\n",
        " 5\r\nhello\r\n",
        "11111111111111111\r\n",
        "5\r\nhelloX\r\n",
        "5\nhello\r\n0\r\n\r\n",
        "0\r\nno colon\r\n\r\n",
        "3;chunk-signature=zz\r\nabc\r\n",
        &long_line,
        &long_trailer,
    ] {
        for step in [1, input.len()] {
            assert_eq!(
                decode(input.as_bytes(), step),
                Err(ParseError::Malformed),
                "{:.40}",
                input
            );
        }
    }
}

#[test]
fn truncated_input_is_never_done() {
    let input = b"3\r\nabc\r\n0\r\n\r\n";
    for n in 0..input.len() {
        assert!(!decode(&input[..n], 4).unwrap().done);
    }
}

//! Ephemeral loopback identity adapted from the SDK payload transport fixture.
//! The certificate pins the generated key and an explicit IP subject alternative name.
pub(super) fn loopback_identity(
    address: [u8; 4],
) -> anyhow::Result<(tonic::transport::Identity, tonic::transport::Certificate)> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use ring::{
        rand::SystemRandom,
        signature::{Ed25519KeyPair, KeyPair},
    };
    use tonic::transport::{Certificate, Identity};
    fn der(tag: u8, content: &[u8]) -> Vec<u8> {
        let mut data = vec![tag];
        match content.len() {
            n @ 0..=127 => data.push(n as u8),
            n @ 128..=255 => data.extend([0x81, n as u8]),
            n => {
                data.push(0x82);
                data.extend(u16::try_from(n).unwrap().to_be_bytes());
            }
        }
        data.extend(content);
        data
    }
    fn bits(bytes: &[u8]) -> Vec<u8> {
        der(3, &[&[0u8][..], bytes].concat())
    }
    fn pem(label: &str, bytes: &[u8]) -> String {
        let mut value = format!("-----BEGIN {label}-----\n");
        for line in STANDARD.encode(bytes).as_bytes().chunks(64) {
            value.push_str(std::str::from_utf8(line).unwrap());
            value.push('\n');
        }
        value.push_str(&format!("-----END {label}-----\n"));
        value
    }
    let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(|_| anyhow::anyhow!("loopback key generation"))?;
    let signer = Ed25519KeyPair::from_pkcs8(key.as_ref())
        .map_err(|_| anyhow::anyhow!("loopback test identity"))?;
    let algorithm = der(0x30, &[6, 3, 0x2b, 0x65, 0x70]); // Ed25519
    let name = der(
        0x30,
        &der(
            0x31,
            &der(
                0x30,
                &[der(6, &[0x55, 4, 3]), der(12, b"localhost")].concat(),
            ),
        ),
    );
    let validity = der(
        0x30,
        &[der(23, b"200101000000Z"), der(23, b"490101000000Z")].concat(),
    );
    let public = der(
        0x30,
        &[algorithm.clone(), bits(signer.public_key().as_ref())].concat(),
    );
    let ip = der(0x87, &address);
    let alt_name = der(
        0x30,
        &[der(6, &[0x55, 0x1d, 17]), der(4, &der(0x30, &ip))].concat(),
    );
    let certificate = der(
        0x30,
        &[
            der(0xa0, &[2, 1, 2]),
            der(2, &[1]),
            algorithm.clone(),
            name.clone(),
            validity,
            name,
            public,
            der(0xa3, &der(0x30, &alt_name)),
        ]
        .concat(),
    );
    let signature = signer.sign(&certificate);
    let signed = der(
        0x30,
        &[certificate, algorithm, bits(signature.as_ref())].concat(),
    );
    let cert = pem("CERTIFICATE", &signed);
    Ok((
        Identity::from_pem(cert.as_bytes(), pem("PRIVATE KEY", key.as_ref())),
        Certificate::from_pem(cert),
    ))
}

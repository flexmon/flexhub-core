
use byteorder::ByteOrder;

#[test]
#[ignore = "requires local file from rowston's machine"]
fn test_parse() {
    let p2 = "/path/to/data/public/data/mobile-demand-sim/aircraft_tracks_base.gfb.gz";
    let b2 = {
        use std::io::Read;
        let f = std::fs::File::open(p2).unwrap();
        let mut gz = flate2::read::GzDecoder::new(f);
        let mut b = Vec::new();
        gz.read_to_end(&mut b).unwrap();
        b
    };
    
    let json_len = byteorder::LittleEndian::read_u32(&b2[4..8]) as usize;
    let json_bytes = &b2[8..8 + json_len];
    println!("aircraft_tracks_base JSON: {}", String::from_utf8_lossy(json_bytes));
}

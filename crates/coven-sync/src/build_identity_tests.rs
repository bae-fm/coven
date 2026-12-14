use super::*;

#[test]
fn this_build_reads_the_identifier_of_coven_s_binary() {
    this_build().unwrap();
}

#[test]
fn every_read_in_one_process_gives_one_build() {
    let first = this_build().unwrap();
    let on_another_thread = std::thread::spawn(this_build).join().unwrap().unwrap();
    assert_eq!(this_build().unwrap(), first);
    assert_eq!(on_another_thread, first);
}

#[test]
fn a_build_is_the_first_16_bytes_of_the_identifier_s_sha_256() {
    // SHA-256("abc") is ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad.
    assert_eq!(build_of(b"abc"), BuildId(0xba78_16bf_8f01_cfea_4141_40de_5dae_2223));
}

fn words(values: &[u32]) -> Vec<u8> {
    values.iter().flat_map(|value| value.to_le_bytes()).collect()
}

const UUID: [u8; 16] = [7; 16];

/// A Mach-O header and its load commands: a segment command, then
/// `last` when it is given.
fn mach_o_headers(last: Option<(u32, &[u8])>) -> Vec<u8> {
    let segment = [words(&[0x19, 72]), vec![0; 64]].concat();
    let last = last.map(|(command, body)| {
        [words(&[command, u32::try_from(8 + body.len()).unwrap()]), body.to_vec()].concat()
    });
    let commands = [segment, last.clone().unwrap_or_default()].concat();
    let count = 1 + u32::from(last.is_some());
    let header = words(&[
        0xfeed_facf,
        0x0100_000c,
        0,
        6,
        count,
        u32::try_from(commands.len()).unwrap(),
        0,
        0,
    ]);
    [header, commands].concat()
}

#[test]
fn a_mach_o_image_s_uuid_is_its_lc_uuid_command_s() {
    let headers = mach_o_headers(Some((0x1b, &UUID)));
    assert_eq!(mach_o::headers_size(&headers[..mach_o::HEADER_SIZE]), Some(headers.len()));
    assert_eq!(mach_o::uuid(&headers), Some(&UUID[..]));
}

#[test]
fn a_mach_o_image_without_lc_uuid_has_none() {
    let headers = mach_o_headers(Some((0x32, &[0; 16])));
    assert_eq!(mach_o::uuid(&headers), None);
    assert_eq!(mach_o::uuid(&mach_o_headers(None)), None);
}

#[test]
fn bytes_that_are_no_64_bit_mach_o_header_have_no_size() {
    let mut headers = mach_o_headers(Some((0x1b, &UUID)));
    headers[0] = 0xce;
    assert_eq!(mach_o::headers_size(&headers[..mach_o::HEADER_SIZE]), None);
}

/// An ELF note in a segment aligned to `align`: its header and name, padded
/// to `align`, then its description, padded to `align`.
fn note(name: &[u8], kind: u32, description: &[u8], align: usize) -> Vec<u8> {
    let pad = |mut bytes: Vec<u8>| {
        bytes.resize(bytes.len().next_multiple_of(align), 0);
        bytes
    };
    let header = words(&[
        u32::try_from(name.len()).unwrap(),
        u32::try_from(description.len()).unwrap(),
        kind,
    ]);
    [pad([header, name.to_vec()].concat()), pad(description.to_vec())].concat()
}

const BUILD_ID: [u8; 20] = [9; 20];

/// Notes aligned to `align`: GNU's property note, another vendor's note of
/// the build id's type, and then the build id.
fn notes_with_a_build_id(align: usize) -> Vec<u8> {
    [
        note(b"GNU\0", 5, &[1; 12], align),
        note(b"Go\0", 3, &[2; 6], align),
        note(b"GNU\0", 3, &BUILD_ID, align),
    ]
    .concat()
}

#[test]
fn an_elf_image_s_build_id_is_its_gnu_build_id_note_s() {
    assert_eq!(elf::gnu_build_id(&notes_with_a_build_id(4), 4), Some(&BUILD_ID[..]));
}

#[test]
fn notes_aligned_to_8_pad_each_header_and_name_and_each_description_to_8() {
    assert_eq!(elf::gnu_build_id(&notes_with_a_build_id(8), 8), Some(&BUILD_ID[..]));
}

/// Two notes in a segment aligned to 8, at the offsets a linker writes them:
/// GNU's property note, whose description starts at byte 16, after the
/// 12-byte header and the 4-byte name, and then the build id's note at byte
/// 32, whose description starts at byte 48.
#[test]
fn a_note_s_description_in_a_segment_aligned_to_8_starts_after_its_header_and_name() {
    let mut notes = vec![0; 72];
    let mut put = |at: usize, bytes: &[u8]| notes[at..at + bytes.len()].copy_from_slice(bytes);
    put(0, &words(&[4, 16, 5]));
    put(12, b"GNU\0");
    put(16, &[1; 16]);
    put(32, &words(&[4, 20, 3]));
    put(44, b"GNU\0");
    put(48, &BUILD_ID);
    assert_eq!(elf::gnu_build_id(&notes, 8), Some(&BUILD_ID[..]));
}

#[test]
fn elf_notes_without_a_gnu_build_id_have_none() {
    let notes = [note(b"GNU\0", 5, &[1; 12], 4), note(b"Android\0", 1, &[3; 4], 4)].concat();
    assert_eq!(elf::gnu_build_id(&notes, 4), None);
}

const CODEVIEW: [u8; 20] = [5; 20];

/// A PE32+ image whose debug directory lists a profile-guided entry and then
/// `codeview`, a CodeView record, when it is given.
fn pe_image(codeview: Option<&[u8]>) -> Vec<u8> {
    let mut image = vec![0; 0x400];
    let mut put = |at: usize, bytes: &[u8]| image[at..at + bytes.len()].copy_from_slice(bytes);
    put(0, b"MZ");
    put(0x3c, &words(&[0x80]));
    put(0x80, b"PE\0\0");
    let optional = 0x98;
    put(optional, &[0x0b, 0x02]);
    put(optional + 56, &words(&[0x400]));
    put(optional + 108, &words(&[16]));
    let entries = if codeview.is_some() { 2 } else { 1 };
    put(optional + 112 + 6 * 8, &words(&[0x300, 28 * entries]));
    put(0x300 + 12, &words(&[13]));
    if let Some(codeview) = codeview {
        let record = [b"RSDS".as_slice(), codeview, b"coven.pdb\0"].concat();
        put(0x31c + 12, &words(&[2, u32::try_from(record.len()).unwrap(), 0x340]));
        put(0x340, &record);
    }
    image
}

#[test]
fn a_pe_image_s_identifier_is_its_codeview_record_s_guid_and_age() {
    let image = pe_image(Some(&CODEVIEW));
    let pe_headers = pe::pe_headers(&image[..pe::DOS_HEADER_SIZE]).unwrap();
    let headers = &image[..pe_headers.end().unwrap()];
    let optional = pe_headers.optional_header(headers).unwrap();
    assert_eq!(optional.image_size(headers), Some(image.len()));
    assert_eq!(optional.codeview(&image), Some(&CODEVIEW[..]));
}

#[test]
fn a_pe_image_without_a_codeview_record_has_none() {
    let image = pe_image(None);
    let optional = pe::pe_headers(&image).unwrap().optional_header(&image).unwrap();
    assert_eq!(optional.codeview(&image), None);
}

#[test]
fn bytes_that_are_no_pe32_plus_image_have_no_optional_header() {
    let mut image = pe_image(Some(&CODEVIEW));
    image[0x98] = 0x0a;
    let pe_headers = pe::pe_headers(&image).unwrap();
    assert!(pe_headers.optional_header(&image).is_none());
    image[0] = b'Z';
    assert!(pe::pe_headers(&image).is_none());
}

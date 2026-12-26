//! Pinned x86_64 MinGW-w64 16.1.0 UCRT (posix-seh, rev 1) C compilation only.
//! Neither the driver nor a second linker belongs on rustc's PATH.
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    io::{self, Read},
    os::windows::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT,
};

const INSTALL: &str = "D:/mingw64";
const AS: &str = "c3666bd7fdd59640d8c7013320b6d12f22e819dd3d6c7d16771e05e4186eb787";

// Hash the very bytes we copy. No shell, subprocess or third-party DLL lookup.
fn sha256(bytes: &[u8]) -> io::Result<[u8; 32]> {
    #[link(name = "crypt32")]
    unsafe extern "system" {
        fn CryptHashCertificate2(
            algorithm: *const u16,
            flags: u32,
            reserved: *mut std::ffi::c_void,
            input: *const u8,
            size: u32,
            output: *mut u8,
            written: *mut u32,
        ) -> i32;
    }
    let mut digest = [0; 32];
    let mut written = 32;
    let size = u32::try_from(bytes.len()).map_err(io::Error::other)?;
    // SAFETY: the algorithm is NUL-terminated, input and output remain live and
    // non-overlapping for the call, with their exact lengths passed in bytes.
    let ok = unsafe {
        CryptHashCertificate2(
            windows_sys::w!("SHA256"),
            0,
            std::ptr::null_mut(),
            bytes.as_ptr(),
            size,
            digest.as_mut_ptr(),
            &mut written,
        )
    };
    if ok == 0 || written != 32 {
        return Err(io::Error::other("cannot validate MinGW image"));
    }
    Ok(digest)
}

fn matches_digest(bytes: &[u8], expected: &str) -> io::Result<bool> {
    let digest = sha256(bytes)?;
    Ok(digest
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>()
        == expected)
}

fn read_install_file(install: &Path, name: &str) -> io::Result<Vec<u8>> {
    let path = install.join(name);
    for dir in path.ancestors().skip(1) {
        let md = dir.symlink_metadata()?;
        if !md.is_dir() || md.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other("redirected MinGW directory"));
        }
    }
    let file = fs::File::options()
        .read(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    if !file.metadata()?.is_file() || !crate::single_link(&file)? {
        return Err(io::Error::other("linked MinGW file"));
    }
    let mut data = Vec::new();
    file.take(48 * 1024 * 1024).read_to_end(&mut data)?;
    Ok(data)
}

// A writable installation prefix alone cannot authenticate the files. Pin
// SHA256(concat(relative UTF-8 name, NUL, SHA256(contents))) in manifest order.
// Do not write even a partial unverified image under the LPAC root.
fn stage(install: &Path, root: &Path) -> io::Result<()> {
    let mut files = Vec::new();
    let mut remaining = 54_066_615;
    let mut manifest = Vec::new();
    let mut add = |name: &str| -> io::Result<()> {
        let data = read_install_file(install, name)?;
        if data.len() > remaining {
            return Err(io::Error::other("oversized MinGW image"));
        }
        remaining -= data.len();
        manifest.extend_from_slice(name.as_bytes());
        manifest.push(0);
        manifest.extend_from_slice(&sha256(&data)?);
        files.push((name.to_owned(), data));
        Ok(())
    };
    for name in [
        "bin/gcc.exe",
        "bin/ar.exe",
        "bin/libwinpthread-1.dll",
        "libexec/gcc/x86_64-w64-mingw32/16.1.0/cc1.exe",
    ] {
        add(name)?;
    }
    for (dir, headers) in [
        ("lib/gcc/x86_64-w64-mingw32/16.1.0/include", GCC_HEADERS),
        ("x86_64-w64-mingw32/include", CRT_HEADERS),
    ] {
        for header in headers.split_ascii_whitespace() {
            add(&format!("{dir}/{header}"))?;
        }
    }
    if !matches_digest(&manifest, MANIFEST)? {
        return Err(io::Error::other("untrusted MinGW image"));
    }
    let stage = tempfile::tempdir_in(root)?;
    for (name, data) in files {
        let dest = stage.path().join(name);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(dest, data)?;
    }
    // cc1 needs clock_gettime64, absent in rustc's own libwinpthread.
    // Keep the verified runtime beside each consumer, outside PATH.
    fs::copy(
        stage.path().join("bin/libwinpthread-1.dll"),
        stage
            .path()
            .join("libexec/gcc/x86_64-w64-mingw32/16.1.0/libwinpthread-1.dll"),
    )?;
    fs::rename(stage.path(), root.join("native"))
}

fn separate(install: &Path, source: &Path) -> io::Result<bool> {
    let normalize = |p: &Path| -> io::Result<std::path::PathBuf> {
        Ok(p.canonicalize()?.to_string_lossy().to_lowercase().into())
    };
    let a = normalize(install)?;
    let b = normalize(source)?;
    Ok(!a.starts_with(&b) && !b.starts_with(&a))
}

pub(super) fn prepare(
    source: &Path,
    root: &Path,
    imports: &Path,
    needs_cc: bool,
    vars: &mut BTreeMap<&str, OsString>,
) -> io::Result<()> {
    configure(Path::new(INSTALL), source, root, imports, needs_cc, vars)
}

fn configure(
    install: &Path,
    source: &Path,
    root: &Path,
    imports: &Path,
    needs_cc: bool,
    vars: &mut BTreeMap<&str, OsString>,
) -> io::Result<()> {
    let available = separate(install, source).unwrap_or(false);
    // dlltool needs as even for pure Rust. Never look it up in host PATH.
    let mut assembler = false;
    if available
        && let Ok(data) = read_install_file(install, "bin/as.exe")
        && matches_digest(&data, AS)?
    {
        fs::write(imports.join("as.exe"), data)?;
        assembler = true;
    }
    if needs_cc {
        // Unrelated packages can share a lockfile with cc. Leave explicit,
        // absent tools for cc-rs to diagnose only if a build actually needs C.
        let bin = if assembler && stage(install, root).is_ok() {
            root.join("native/bin")
        } else {
            vars.insert("CC_FORCE_DISABLE", "1".into());
            root.join("missing-trusted-mingw")
        };
        vars.insert("CC", bin.join("gcc.exe").into_os_string());
        vars.insert("AR", bin.join("ar.exe").into_os_string());
    }
    Ok(())
}

// C header dependency closure for SQLite and tree-sitter, no C++ or host libraries.

const MANIFEST: &str = "7398121303cf01eea6dde3d7cfee6bcaa36da5d28419d11e23d21b4b4263a1d2";
const GCC_HEADERS: &str = "
adxintrin.h ammintrin.h amxavx512intrin.h amxbf16intrin.h amxcomplexintrin.h amxfp16intrin.h
amxfp8intrin.h amxint8intrin.h amxmovrsintrin.h amxtf32intrin.h amxtileintrin.h
avx10_2bf16intrin.h avx10_2convertintrin.h avx10_2copyintrin.h avx10_2mediaintrin.h
avx10_2minmaxintrin.h avx10_2satcvtintrin.h avx2intrin.h avx512bf16intrin.h
avx512bf16vlintrin.h avx512bitalgintrin.h avx512bitalgvlintrin.h avx512bmmintrin.h
avx512bmmvlintrin.h avx512bwintrin.h avx512cdintrin.h avx512dqintrin.h avx512fintrin.h
avx512fp16intrin.h avx512fp16vlintrin.h avx512ifmaintrin.h avx512ifmavlintrin.h
avx512vbmi2intrin.h avx512vbmi2vlintrin.h avx512vbmiintrin.h avx512vbmivlintrin.h
avx512vlbwintrin.h avx512vldqintrin.h avx512vlintrin.h avx512vnniintrin.h avx512vnnivlintrin.h
avx512vp2intersectintrin.h avx512vp2intersectvlintrin.h avx512vpopcntdqintrin.h
avx512vpopcntdqvlintrin.h avxifmaintrin.h avxintrin.h avxneconvertintrin.h avxvnniint16intrin.h
avxvnniint8intrin.h avxvnniintrin.h bmi2intrin.h bmiintrin.h cetintrin.h cldemoteintrin.h
clflushoptintrin.h clwbintrin.h clzerointrin.h cmpccxaddintrin.h cpuid.h emmintrin.h
enqcmdintrin.h f16cintrin.h fma4intrin.h fmaintrin.h fxsrintrin.h gfniintrin.h hresetintrin.h
ia32intrin.h immintrin.h keylockerintrin.h limits.h lwpintrin.h lzcntintrin.h mm3dnow.h
mm_malloc.h mmintrin.h movdirintrin.h movrsintrin.h mwaitintrin.h mwaitxintrin.h
pconfigintrin.h pkuintrin.h pmmintrin.h popcntintrin.h prfchiintrin.h prfchwintrin.h
raointintrin.h rdseedintrin.h rtmintrin.h serializeintrin.h sgxintrin.h sha512intrin.h
shaintrin.h sm3intrin.h sm4intrin.h smmintrin.h stdarg.h stdatomic.h stdbool.h stddef.h
stdint.h syslimits.h tbmintrin.h tmmintrin.h tsxldtrkintrin.h uintrintrin.h usermsrintrin.h
vaesintrin.h vpclmulqdqintrin.h waitpkgintrin.h wbnoinvdintrin.h wmmintrin.h x86gprintrin.h
x86intrin.h xmmintrin.h xopintrin.h xsavecintrin.h xsaveintrin.h xsaveoptintrin.h
xsavesintrin.h xtestintrin.h";
const CRT_HEADERS: &str = "
_bsd_types.h _mingw.h _mingw_mac.h _mingw_off_t.h _mingw_secapi.h _mingw_stat64.h
_mingw_stdarg.h _mingw_unicode.h _timeval.h apiset.h apisetcconv.h assert.h basetsd.h bcrypt.h
bemapiset.h cderr.h cguid.h combaseapi.h commdlg.h concurrencysal.h consoleapi.h consoleapi2.h
consoleapi3.h corecrt.h corecrt_startup.h corecrt_stdio_config.h corecrt_wconio.h
corecrt_wctype.h corecrt_wstdlib.h crtdefs.h ctype.h datetimeapi.h dde.h ddeml.h debugapi.h
dlgs.h dpapi.h driverspecs.h errhandlingapi.h errno.h excpt.h fcntl.h fibersapi.h fileapi.h
fltwinerror.h getopt.h guiddef.h handleapi.h heapapi.h imm.h inaddr.h interlockedapi.h intrin.h
inttypes.h io.h ioapiset.h jobapi.h joystickapi.h ktmtypes.h libloaderapi.h limits.h lzexpand.h
malloc.h math.h mciapi.h mcx.h memoryapi.h minwinbase.h minwindef.h mmeapi.h mmiscapi.h
mmiscapi2.h mmsyscom.h mmsystem.h msxml.h namedpipeapi.h namespaceapi.h nb30.h ncrypt.h oaidl.h
objbase.h objidl.h objidlbase.h ole2.h oleauto.h oleidl.h playsoundapi.h poppack.h process.h
processenv.h processthreadsapi.h processtopologyapi.h profileapi.h propidl.h prsht.h
psdk_inc/_fd_types.h psdk_inc/_ip_mreq1.h psdk_inc/_ip_types.h psdk_inc/_socket_types.h
psdk_inc/_wsa_errnos.h psdk_inc/_wsadata.h psdk_inc/_xmitfile.h psdk_inc/intrin-impl.h
pshpack1.h pshpack2.h pshpack4.h pshpack8.h pthread_compat.h pthread_time.h pthread_unistd.h
realtimeapiset.h reason.h rpc.h rpcasync.h rpcdce.h rpcdcep.h rpcndr.h rpcnsi.h rpcnsip.h
rpcnterr.h rpcsal.h sal.h sdkddkver.h sec_api/stdio_s.h sec_api/stdlib_s.h sec_api/stralign_s.h
sec_api/string_s.h sec_api/sys/timeb_s.h sec_api/wchar_s.h sec_api/wconio_s.h
securityappcontainer.h securitybaseapi.h servprov.h setjmp.h shellapi.h specstrings.h stdarg.h
stddef.h stdint.h stdio.h stdlib.h stralign.h string.h stringapiset.h swprintf.inl synchapi.h
sys/param.h sys/stat.h sys/time.h sys/timeb.h sys/types.h sys/utime.h sysinfoapi.h
systemtopologyapi.h threadpoolapiset.h threadpoollegacyapiset.h time.h timeapi.h timezoneapi.h
tvout.h uchar.h unistd.h unknwn.h unknwnbase.h urlmon.h utilapiset.h utime.h vadefs.h
virtdisk.h wchar.h wctype.h winapifamily.h winbase.h wincon.h wincontypes.h wincrypt.h windef.h
windows.h winefs.h winerror.h wingdi.h winioctl.h winnetwk.h winnls.h winnt.h winperf.h
winreg.h winscard.h winsmcrd.h winsock.h winspool.h winsvc.h winuser.h winver.h wnnc.h
wow64apiset.h wtypes.h wtypesbase.h";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_tools_do_not_fall_back_to_candidate() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let source = root.join("source");
        fs::create_dir(&source).unwrap();
        fs::write(source.join("gcc.exe"), "candidate").unwrap();
        fs::write(source.join("ar.exe"), "candidate").unwrap();
        let mut vars = BTreeMap::new();
        configure(
            &root.join("absent"),
            &source,
            root,
            &root.join("imports"),
            true,
            &mut vars,
        )
        .unwrap();
        assert_eq!(vars["CC_FORCE_DISABLE"], "1");
        for key in ["CC", "AR"] {
            let path = Path::new(&vars[key]);
            assert!(path.starts_with(root.join("missing-trusted-mingw")) && !path.exists());
        }
        vars.clear();
        configure(
            &root.join("absent"),
            &source,
            root,
            &root.join("imports"),
            false,
            &mut vars,
        )
        .unwrap();
        assert!(vars.is_empty());
        assert!(!root.join("native").exists());
    }

    #[test]
    fn reject_overlapping_or_forged_installation() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let bin = root.join("bin");
        fs::create_dir(&bin).unwrap();
        assert!(!separate(root, &bin).unwrap());
        assert!(!separate(&bin, root).unwrap());
        fs::write(bin.join("as.exe"), "not the pinned assembler").unwrap();
        let mut vars = BTreeMap::new();
        let other = tempfile::tempdir().unwrap();
        configure(
            root,
            other.path(),
            other.path(),
            other.path(),
            true,
            &mut vars,
        )
        .unwrap();
        assert!(!other.path().join("as.exe").exists());
        assert!(!Path::new(&vars["CC"]).exists());
    }

    #[test]
    fn reject_linked_tool_and_redirected_parent() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        fs::write(root.join("target"), "private").unwrap();
        fs::hard_link(root.join("target"), root.join("gcc.exe")).unwrap();
        assert!(read_install_file(root, "gcc.exe").is_err());
        let sub = root.join("real");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("target"), "private").unwrap();
        std::os::windows::fs::symlink_dir(&sub, root.join("redirect")).unwrap();
        assert!(read_install_file(root, "redirect/target").is_err());
    }
}

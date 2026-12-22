//! Folders in object storage (ADR 0041): listing the objects below a URL such as
//! `s3://bucket/folder/`, and opening many of them at once.
//!
//! S3, the stores that speak its protocol and Google Cloud Storage answer the
//! same listing request; Azure has its own. All answer with XML, a page at a time.

use super::*;
use crate::dataset::FoundFile;

/// Objects of a folder opened at once.
pub(super) const PARALLEL_OPENS: usize = 16;
/// Objects asked for in one page of a listing: the most S3 gives.
const LIST_PAGE: usize = 1_000;
/// Largest page of a listing read: names are at most 1,024 bytes, and take three
/// times that when percent-encoded.
const MAX_LIST_PAGE_BYTES: usize = 8 * 1024 * 1024;
/// Read from the end of each file with one request; most footers fit.
const FOOTER_BYTES: u64 = 64 * 1024;

/// An object below a folder.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Listed {
    /// Its name below the folder.
    pub(crate) name: String,
    pub(crate) size: u64,
}

/// Splits an `s3`, `gs` or `az` URL into its bucket (for `az`, account and
/// container) and the rest. `None` when it names no bucket, or is another URL.
fn split_bucket(url: &str) -> Option<(&str, &str)> {
    let (scheme, rest) = url.split_once("://")?;
    let parts = match scheme.to_ascii_lowercase().as_str() {
        "s3" | "gs" => 1,
        "az" => 2,
        _ => return None,
    };
    let mut names = rest.splitn(parts + 1, '/');
    if names
        .by_ref()
        .take(parts)
        .filter(|name| !name.is_empty())
        .count()
        < parts
    {
        return None;
    }
    let key = names.next().unwrap_or_default();
    let bucket = url.strip_suffix(key)?.trim_end_matches('/');
    Some((bucket, key))
}

/// `path` as the URL of a folder PAVI can list, ending with `/`.
pub(crate) fn as_folder(path: &Path) -> Option<PathBuf> {
    let url = path.to_str()?;
    split_bucket(url)?;
    Some(PathBuf::from(format!("{}/", url.trim_end_matches('/'))))
}

/// Whether the URL `path` can only be a folder: a bucket, or a name ending with `/`.
pub(crate) fn is_folder(path: &Path) -> bool {
    path.to_str()
        .and_then(split_bucket)
        .is_some_and(|(_, key)| key.is_empty() || key.ends_with('/'))
}

/// The first `limit` objects below `folder` (see [`as_folder`]), at any depth.
pub(crate) fn list(
    folder: &Path,
    limit: usize,
    cancelled: &dyn Fn() -> bool,
) -> Result<Vec<Listed>> {
    let url = folder.to_str().context("the URL is not valid text")?;
    let (bucket, prefix) =
        split_bucket(url).ok_or_else(|| anyhow!("{url} is not a folder PAVI can list"))?;
    let azure = bucket.to_ascii_lowercase().starts_with("az:");
    let mut objects = Vec::new();
    let mut next: Option<String> = None;
    while objects.len() < limit {
        if cancelled() {
            return Err(Cancelled.into());
        }
        let count = (limit - objects.len()).min(LIST_PAGE);
        let query = list_query(azure, prefix, count, next.as_deref());
        let bucket = format!("{bucket}/");
        let page = run_request(
            move |stop| {
                let (target, response) = first_request(&bucket, &query, None, stop)?;
                check_status(response.status().as_u16(), &bucket, &target)?;
                let body = response.into_body().into_with_config();
                let reader = body.limit(MAX_LIST_PAGE_BYTES as u64 + 1).reader();
                read_body(reader, MAX_LIST_PAGE_BYTES, stop)
            },
            cancelled,
        )
        .with_context(|| format!("list {url}"))?;
        let page = String::from_utf8(page).with_context(|| format!("list {url}"))?;
        let (found, after) = parse_page(&page, prefix).with_context(|| format!("list {url}"))?;
        objects.extend(found);
        if after.is_none() {
            break;
        }
        if after == next {
            bail!("list {url}: the server sent the same page twice");
        }
        next = after;
    }
    objects.truncate(limit);
    Ok(objects)
}

/// The query that lists `count` objects whose names start with `prefix`, its
/// parameters in the order signing needs.
fn list_query(azure: bool, prefix: &str, count: usize, next: Option<&str>) -> String {
    let encode = |text: &str| encode_path(text).replace('/', "%2F");
    let prefix = encode(prefix);
    let next = next.map(encode);
    if azure {
        let marker = next.map_or_else(String::new, |next| format!("&marker={next}"));
        format!("comp=list{marker}&maxresults={count}&prefix={prefix}&restype=container")
    } else {
        let token = next.map_or_else(String::new, |next| format!("continuation-token={next}&"));
        format!("{token}encoding-type=url&list-type=2&max-keys={count}&prefix={prefix}")
    }
}

/// The objects in one page of a listing, and what to ask for the next one with.
fn parse_page(xml: &str, prefix: &str) -> Result<(Vec<Listed>, Option<String>)> {
    if !xml.contains("<ListBucketResult") && !xml.contains("<EnumerationResults") {
        bail!("the server didn't answer with a listing");
    }
    let encoded = element(xml, "EncodingType") == Some("url");
    let blocks = |tag: &str| xml.split(&format!("<{tag}>")).skip(1).collect::<Vec<_>>();
    // `Contents` with a `Key` from S3 and Google, `Blob` with a `Name` from Azure.
    let mut objects = Vec::new();
    for (block, name, size) in blocks("Contents")
        .into_iter()
        .map(|block| (block, "Key", "Size"))
        .chain(
            blocks("Blob")
                .into_iter()
                .map(|block| (block, "Name", "Content-Length")),
        )
    {
        let name = element(block, name).context("an object in the listing has no name")?;
        let name = if encoded {
            percent_decode(&name.replace('+', " "))
        } else {
            unescape(name)
        };
        let size = element(block, size)
            .and_then(|size| size.parse().ok())
            .with_context(|| format!("the listing gives no size for {name}"))?;
        // Consoles make a folder by writing an empty object called `folder/`.
        if let Some(name) = name.strip_prefix(prefix)
            && !name.is_empty()
            && !name.ends_with('/')
        {
            objects.push(Listed {
                name: name.to_owned(),
                size,
            });
        }
    }
    let next = element(xml, "NextContinuationToken")
        .or_else(|| element(xml, "NextMarker"))
        .filter(|next| !next.is_empty())
        .map(unescape);
    // A store that only knows S3's older listing would leave out files unnoticed.
    if next.is_none() && element(xml, "IsTruncated") == Some("true") {
        bail!("the server cut the listing short");
    }
    Ok((objects, next))
}

/// The text of the first element called `name`. The markup of a listing has no
/// attributes on these elements, and text in it can't hold a `<`.
fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = xml.split_once(&format!("<{name}>"))?;
    let (text, _) = rest.split_once('<')?;
    Some(text)
}

/// Replaces XML's escapes; one it doesn't know is kept as written.
fn unescape(text: &str) -> String {
    let mut parts = text.split('&');
    let mut plain = parts.next().unwrap_or_default().to_owned();
    for part in parts {
        let (name, rest) = part.split_once(';').unwrap_or((part, ""));
        let character = match name {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            _ => name.strip_prefix('#').and_then(|code| {
                let code = match code.strip_prefix('x') {
                    Some(hex) => u32::from_str_radix(hex, 16).ok()?,
                    None => code.parse().ok()?,
                };
                char::from_u32(code)
            }),
        };
        match character {
            Some(character) => {
                plain.push(character);
                plain.push_str(rest);
            }
            None => {
                plain.push('&');
                plain.push_str(part);
            }
        }
    }
    plain
}

/// Opens `files`, [`PARALLEL_OPENS`] at a time, each with the end of the file
/// already read, where its footer is. They share one range cache.
pub(crate) fn open_all(files: &[FoundFile]) -> impl Iterator<Item = Result<RemoteObject>> + use<> {
    let cache = SharedCache::default();
    let files = files
        .iter()
        .map(|file| (file.path.clone(), file.size))
        .collect::<Vec<_>>();
    let mut groups = files
        .chunks(PARALLEL_OPENS)
        .map(<[_]>::to_vec)
        .collect::<VecDeque<_>>();
    std::iter::from_fn(move || groups.pop_front()).flat_map(move |group| open_group(&group, &cache))
}

fn open_group(files: &[(PathBuf, Option<u64>)], cache: &SharedCache) -> Vec<Result<RemoteObject>> {
    let flags = interrupt_flags();
    std::thread::scope(|scope| {
        let opening = files
            .iter()
            .map(|(path, size)| {
                let flags = &flags;
                std::thread::Builder::new()
                    .name("pavi-open".to_owned())
                    .spawn_scoped(scope, move || {
                        interruptible(flags, || open_one(path, *size, cache))
                            .with_context(|| format!("open {}", path.display()))
                    })
            })
            .collect::<Vec<_>>();
        opening
            .into_iter()
            .map(|thread| {
                thread
                    .context("start a thread")?
                    .join()
                    .map_err(|_| anyhow!("a thread opening a file stopped"))?
            })
            .collect()
    })
}

fn open_one(path: &Path, size: Option<u64>, cache: &SharedCache) -> Result<RemoteObject> {
    let url = path.to_str().context("the URL is not valid text")?;
    let object = match size {
        // Listing the folder found the bucket's region already.
        Some(size) => RemoteObject::new(
            resolve(url, "", &region_environment(url)?)?,
            size,
            Arc::clone(cache),
        ),
        None => RemoteObject::open_in(url, 1, Arc::clone(cache))?,
    };
    if !object.supports_ranges() {
        bail!("the server doesn't answer range requests");
    }
    let end = object.len().min(FOOTER_BYTES);
    let tail = object.read_range(object.len() - end, usize::try_from(end)?)?;
    // The file ends with its footer's length and `PAR1`; a larger one is read whole.
    if let Some([a, b, c, d, b'P', b'A', b'R', b'1']) = tail.last_chunk() {
        let footer = u64::from(u32::from_le_bytes([*a, *b, *c, *d])) + 8;
        if footer > end && footer <= object.len() {
            object.read_range(object.len() - footer, usize::try_from(footer)?)?;
        }
    }
    Ok(object)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(name: &str, size: u64) -> Listed {
        Listed {
            name: name.into(),
            size,
        }
    }

    #[test]
    fn tells_folders_from_objects() {
        let folder = |url: &str| {
            let folder = as_folder(Path::new(url))?;
            Some((folder.to_str()?.to_owned(), is_folder(Path::new(url))))
        };
        let yes = |url: &str| Some((url.to_owned(), true));
        assert_eq!(folder("s3://b"), yes("s3://b/"));
        assert_eq!(folder("s3://b/"), yes("s3://b/"));
        assert_eq!(folder("gs://b/x/y/"), yes("gs://b/x/y/"));
        assert_eq!(
            folder("az://account/container"),
            yes("az://account/container/")
        );
        assert_eq!(folder("s3://b/x"), Some(("s3://b/x/".to_owned(), false)));
        for url in ["az://account", "s3://", "s3:", "https://host/x/", "C:\\x"] {
            assert_eq!(folder(url), None, "{url}");
        }
        assert_eq!(split_bucket("az://a/c/d/e"), Some(("az://a/c", "d/e")));
        assert_eq!(split_bucket("s3://b/b"), Some(("s3://b", "b")));
        // Names joined to a folder keep their slashes on Windows too.
        assert_eq!(
            Path::new("s3://b/x/").join("_delta_log/").to_str(),
            Some("s3://b/x/_delta_log/")
        );
    }

    #[test]
    fn lists_with_each_stores_request() {
        let environment = Environment {
            azure_sas: Some("?sv=1&sig=x".into()),
            ..Environment::default()
        };
        let url = |bucket: &str, query: &str| resolve(bucket, query, &environment).unwrap().url;
        let query = list_query(false, "a b/", 1000, Some("t/+="));
        assert_eq!(
            url("s3://bucket/", &query),
            "https://bucket.s3.us-east-1.amazonaws.com/?continuation-token=t%2F%2B%3D&\
             encoding-type=url&list-type=2&max-keys=1000&prefix=a%20b%2F"
        );
        assert_eq!(
            url("gs://bucket/", &list_query(false, "x/", 1, None)),
            "https://storage.googleapis.com/bucket/?encoding-type=url&list-type=2&max-keys=1&\
             prefix=x%2F"
        );
        assert_eq!(
            url("az://acct/box/", &list_query(true, "x/", 5, Some("m"))),
            "https://acct.blob.core.windows.net/box?comp=list&marker=m&maxresults=5&\
             prefix=x%2F&restype=container&sv=1&sig=x"
        );
    }

    #[test]
    fn reads_the_pages_of_each_store() {
        let s3 = "<?xml version=\"1.0\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/\">\
            <Name>b</Name><Prefix>x%2F</Prefix><EncodingType>url</EncodingType>\
            <NextContinuationToken>a&amp;b=</NextContinuationToken>\
            <Contents><Key>x%2F</Key><Size>0</Size></Contents>\
            <Contents><Key>x%2Fa+b%2Bc%3D1/d.parquet</Key><Size>12</Size></Contents>\
            <Contents><Key>x/folder/</Key><Size>0</Size></Contents></ListBucketResult>";
        let (objects, next) = parse_page(s3, "x/").unwrap();
        assert_eq!(objects, [listed("a b+c=1/d.parquet", 12)]);
        assert_eq!(next.as_deref(), Some("a&b="));

        let azure = "\u{feff}<?xml version=\"1.0\"?><EnumerationResults ServiceEndpoint=\"https://x/\">\
            <Prefix>x/</Prefix><Blobs><Blob><Name>x/a+&#x26;%20&lt;1.parquet</Name><Properties>\
            <Content-Length>7</Content-Length><Content-Type>a</Content-Type></Properties></Blob>\
            </Blobs><NextMarker /></EnumerationResults>";
        let (objects, next) = parse_page(azure, "x/").unwrap();
        assert_eq!(objects, [listed("a+&%20<1.parquet", 7)]);
        assert_eq!(next, None);

        let empty = "<ListBucketResult><KeyCount>0</KeyCount></ListBucketResult>";
        assert_eq!(parse_page(empty, "").unwrap(), (Vec::new(), None));
        for bad in [
            "<html>Sign in</html>",
            "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
            "<ListBucketResult><Contents><Size>1</Size></Contents>",
            "<ListBucketResult><Contents><Key>a</Key><Size>-1</Size></Contents>",
        ] {
            assert!(parse_page(bad, "").is_err(), "{bad}");
        }
        assert_eq!(
            unescape("a & b &amp &nope; &#xD800; &"),
            "a & b &amp &nope; &#xD800; &"
        );
    }
}

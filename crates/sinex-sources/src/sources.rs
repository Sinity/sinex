//! Every source, one module per family, registered in one list.
macro_rules! input_format {
    ($vis:vis $name:ident = $format:literal { request: $request:expr }) => {
        input_format! { $vis $name = $format {
            specs: [$request.spec], source: |_| Ok(Box::new($request.source())),
            discovery: ::sinex_source_core::discovery::DiscoverySpec::DEFAULT,
            plan: none, reader: none,
        } }
    };
    ($(#[$attr:meta])* $vis:vis $name:ident = $format:literal {
        specs: [$first:expr $(, $spec:expr)* $(,)?], parser: |$b:ident| $parser:expr,
        $($fields:tt)*
    }) => {
        input_format!(@fields [$($attr),*] $vis $name = $format;
            (|| vec![&$first $(, &$spec)*]);
            (|$b| Ok(Box::new(::sinex_source_core::DeclaredSource { spec: $first, parser: $parser })));
            $($fields)*
        );
    };
    ($(#[$attr:meta])* $vis:vis $name:ident = $format:literal {
        specs: [$($spec:expr),+ $(,)?], source: $source:expr,
        $($fields:tt)*
    }) => {
        input_format!(@fields [$($attr),*] $vis $name = $format;
            (|| vec![$(&$spec),+]); ($source); $($fields)*
        );
    };
    ($(#[$attr:meta])* $vis:vis $name:ident = $format:literal {
        specs: $specs:expr, source: $source:expr,
        $($fields:tt)*
    }) => {
        input_format!(@fields [$($attr),*] $vis $name = $format; ($specs); ($source); $($fields)*);
    };
    (@fields [$($attr:meta),*] $vis:vis $name:ident = $format:literal; ($specs:expr); ($source:expr);
        discovery: $discovery:expr,
        $(accepts: [$($accept:expr),* $(,)?],)?
        $(discover: $discover:expr,)?
        plan: $plan:ident, $($reader:tt)*
    ) => {
        input_format!(@reading [$($attr),*] $vis $name = $format; ($specs); ($source);
            $discovery; [$($($accept),*)?]; [$($discover)?];
            input_format!(@plan ($specs) $plan); $($reader)*
        );
    };
    (@fields [$($attr:meta),*] $vis:vis $name:ident = $format:literal; ($specs:expr); ($source:expr);
        discovery: $discovery:expr,
        $(accepts: [$($accept:expr),* $(,)?],)?
        $(discover: $discover:expr,)?
        plan: |$i:ident, $s:ident $(, $walk:ident)?| $body:expr, $($reader:tt)*
    ) => {
        input_format!(@reading [$($attr),*] $vis $name = $format; ($specs); ($source);
            $discovery; [$($($accept),*)?]; [$($discover)?];
            Some(|$i, $s, _walk| { $(let $walk = _walk;)? $body }); $($reader)*
        );
    };
    (@reading [$($attr:meta),*] $vis:vis $name:ident = $format:literal; ($specs:expr); ($source:expr);
        $discovery:expr; [$($accept:expr),*]; [$($discover:expr)?]; $plan:expr;
        reader: $kind:ident $(($driver:path))?, $(capture: $capture:expr,)? $(catches_up: $catches_up:expr,)?
    ) => {
        input_format!(@build [$($attr),*] $vis $name = $format; ($specs); ($source);
            $discovery; [$($accept),*]; [$($discover)?]; $plan;
            input_format!(@reader $kind $(($driver))?); [$($capture)?]; [$($catches_up)?]
        );
    };
    (@reading [$($attr:meta),*] $vis:vis $name:ident = $format:literal; ($specs:expr); ($source:expr);
        $discovery:expr; [$($accept:expr),*]; [$($discover:expr)?]; $plan:expr;
        reader: |$b:ident $(, $clock:ident)?| $body:expr, $(capture: $capture:expr,)? $(catches_up: $catches_up:expr,)?
    ) => {
        input_format!(@build [$($attr),*] $vis $name = $format; ($specs); ($source);
            $discovery; [$($accept),*]; [$($discover)?]; $plan;
            Some(|_clock, $b| { $(let $clock = _clock;)? $body }); [$($capture)?]; [$($catches_up)?]
        );
    };
    (@build [$($attr:meta),*] $vis:vis $name:ident = $format:literal; ($specs:expr); ($source:expr);
        $discovery:expr; [$($accept:expr),*]; [$($discover:expr)?]; $plan:expr;
        $reader:expr; [$($capture:expr)?]; [$($catches_up:expr)?]
    ) => {
        $(#[$attr])*
        $vis const $name: ::sinex_source_core::InputFormat = ::sinex_source_core::InputFormat {
            name: $format, specs: $specs, source: $source, discovery: $discovery,
            accepts: &[$($accept),*],
            discover: input_format!(@discover $($discover)?),
            plan: $plan,
            reader: $reader, capture: input_format!(@capture $($capture)?),
            catches_up: input_format!(@catches_up $($catches_up)?),
        };
    };
    (@discover) => { $crate::discovery::discover_format };
    (@discover $discover:expr) => { $discover };
    (@catches_up) => { false };
    (@catches_up $catches_up:expr) => { $catches_up };
    (@capture) => { None };
    (@capture $capture:expr) => { Some($capture) };
    (@reader none) => { None };
    (@reader $kind:ident($driver:path)) => { Some(|_, b| Ok(::sinex_source_core::binding::$kind($driver(b.input.clone(), b.settings.host.clone())))) };
    (@plan ($specs:expr) single) => { Some(|i, s, _| Ok(::sinex_source_core::binding::single(($specs)()[0], i, s))) };
    (@plan ($specs:expr) per_file) => { Some(|i, s, walk| walk.per_file(($specs)()[0], i, s, false, ::sinex_source_core::binding::any)) };
    (@plan ($specs:expr) none) => { None };
    (@plan ($specs:expr) $plan:expr) => { Some($plan) };
}
pub(crate) use input_format;

#[cfg(feature = "full")]
pub mod activitywatch;
#[cfg(feature = "full")]
pub mod arbtt;
#[cfg(feature = "full")]
pub mod asciinema;
#[cfg(feature = "full")]
pub mod atuin;
#[cfg(feature = "full")]
pub mod bash;
pub mod bus;
#[cfg(feature = "full")]
pub mod calendar;
#[cfg(feature = "full")]
pub mod chromium;
/// The Wayland clipboard and primary selection.
pub mod clipboard;
#[cfg(feature = "full")]
pub mod documents;
pub(crate) mod fields;
pub mod file_watch;
#[cfg(feature = "full")]
pub mod fish;
#[cfg(feature = "full")]
pub mod gmail;
#[cfg(feature = "full")]
pub mod goodreads;
#[cfg(feature = "full")]
pub mod google_takeout;
#[cfg(feature = "full")]
pub mod hledger;
pub mod hyprland;
/// The keyboard and pointer log (scribe-tap).
#[cfg(feature = "full")]
pub mod input_log;
pub mod journald;
/// kitty scrollback snapshots in the Sinnix lake.
pub mod kitty_scrollback;
/// The media library: scans of library roots and library requests.
#[cfg(feature = "full")]
pub mod library;
#[cfg(feature = "full")]
pub mod mail;
/// Live mail over IMAP, with IDLE and XOAUTH2.
#[cfg(feature = "full")]
pub mod mail_imap;
/// Screen stills and audio segments on the `Media` driver.
pub mod media_capture;
#[cfg(feature = "full")]
pub mod messenger;
#[cfg(feature = "full")]
pub mod notes;
#[cfg(feature = "full")]
pub mod ocr_import;
#[cfg(feature = "full")]
pub mod operator;
#[cfg(feature = "full")]
pub mod outlook;
/// The forward crawl of browser-history pages, opt-in per domain.
#[cfg(feature = "full")]
pub mod page_crawl;
#[cfg(feature = "full")]
pub mod raindrop;
#[cfg(feature = "full")]
pub mod reddit;
/// Commits in local repositories (`code.git`).
#[cfg(feature = "full")]
pub mod repository;
/// The material of a request Sinex writes itself.
pub mod request;
#[cfg(feature = "full")]
pub mod samsung_cloud;
#[cfg(feature = "full")]
pub mod samsung_health;
#[cfg(feature = "full")]
pub mod samsung_sms;
/// The session integration socket: Neovim and kitty integrations.
pub mod session_socket;
/// Numbering shell history records, shared by zsh, bash and fish.
#[cfg(feature = "full")]
pub(crate) mod shell_history;
/// The Sinnix capture lake's lanes.
#[cfg(feature = "full")]
pub mod sinnix_lake;
#[cfg(feature = "full")]
pub mod sleep_as_android;
#[cfg(feature = "full")]
pub mod spotify;
#[cfg(feature = "full")]
pub mod takeout_chrome;
/// Sinex's own state, sampled by the daemon.
pub mod telemetry;
pub(crate) mod terminal_text;
pub mod text_history;
pub(crate) mod titles;
#[cfg(feature = "full")]
pub mod transcript;
#[cfg(feature = "full")]
pub mod weechat;
#[cfg(feature = "full")]
pub mod wykop;
#[cfg(feature = "full")]
pub mod zsh;

#[cfg(feature = "full")]
pub mod agentctl;

#[cfg(feature = "full")]
pub mod beads;

#[cfg(feature = "full")]
pub mod freedom;

#[cfg(feature = "full")]
pub mod github;

#[cfg(feature = "full")]
pub mod machine_records;

#[cfg(feature = "full")]
pub mod machine_telemetry;

#[cfg(feature = "full")]
pub mod messenger_sqlite;

#[cfg(feature = "full")]
pub mod reddit_archive;

#[cfg(feature = "full")]
pub mod router;

#[cfg(feature = "full")]
pub mod taskwarrior;

pub mod machine_resources;
pub mod udev;

use sinex_source_core::binding::{Binding, InputFormat, Settings};
use sinex_source_core::registry::{Source, SourceSpec};

/// Every input format and the sources that read it: the one list the
/// catalog, staging, the binding runner, `sinex-session` and replay all
/// work from.
pub fn formats() -> &'static [&'static InputFormat] {
    #[cfg(not(feature = "full"))]
    const FORMATS: &[&InputFormat] = &[
        &hyprland::FORMAT,
        &journald::FORMAT,
        &file_watch::FORMAT,
        &kitty_scrollback::FORMAT,
        &bus::FORMAT,
        &clipboard::FORMAT,
        &session_socket::FORMAT,
        &media_capture::FORMAT,
        &udev::FORMAT,
        &machine_resources::FORMAT,
    ];
    // Order selects the default when several formats read the same source name.
    #[cfg(feature = "full")]
    const FORMATS: &[&InputFormat] = &[
        &hledger::FORMAT,
        &text_history::FORMAT,
        &documents::FORMAT,
        &transcript::JSON_FORMAT,
        &transcript::WHISPER_FORMAT,
        &transcript::TEXT_FORMAT,
        &transcript::WEBVTT_FORMAT,
        &transcript::SRT_FORMAT,
        &ocr_import::JSON_FORMAT,
        &ocr_import::TSV_FORMAT,
        &ocr_import::TEXT_FORMAT,
        &udev::FORMAT,
        &machine_resources::FORMAT,
        &taskwarrior::FORMAT,
        &router::FORMAT,
        &reddit_archive::FORMAT,
        &messenger_sqlite::FORMAT,
        &machine_telemetry::FORMAT,
        &machine_records::FORMAT,
        &github::FORMAT,
        &freedom::FORMAT,
        &beads::FORMAT,
        &agentctl::FORMAT,
        &atuin::FORMAT,
        &zsh::FORMAT,
        &bash::FORMAT,
        &fish::FORMAT,
        &hyprland::FORMAT,
        &journald::FORMAT,
        &file_watch::FORMAT,
        &activitywatch::FORMAT,
        &journald::EXPORT_FORMAT,
        &repository::FORMAT,
        &chromium::FORMAT,
        &takeout_chrome::FORMAT,
        &spotify::FORMAT,
        &raindrop::FORMAT,
        &notes::FORMAT,
        &mail::MBOX_FORMAT,
        &mail::MAILDIR_FORMAT,
        &mail_imap::FORMAT,
        #[cfg(feature = "full")]
        &gmail::FORMAT,
        #[cfg(feature = "full")]
        &outlook::FORMAT,
        &outlook::CSV_FORMAT,
        &weechat::FORMAT,
        &calendar::FORMAT,
        &google_takeout::FORMAT,
        &goodreads::FORMAT,
        &messenger::FORMAT,
        &sleep_as_android::FORMAT,
        &wykop::FORMAT,
        &reddit::FORMAT,
        &samsung_health::FORMAT,
        &samsung_sms::FORMAT,
        &samsung_cloud::FORMAT,
        &arbtt::FORMAT,
        &asciinema::FORMAT,
        &kitty_scrollback::FORMAT,
        &input_log::FORMAT,
        &operator::RAW_LOG_FORMAT,
        &operator::STEERING_FORMAT,
        &sinnix_lake::FORMAT,
        &bus::FORMAT,
        &clipboard::FORMAT,
        &session_socket::FORMAT,
        &media_capture::FORMAT,
        &library::FORMAT,
        &request::coverage::FORMAT,
        &request::forecast::FORMAT,
        &request::duplicate_decision::FORMAT,
        &request::query::FORMAT,
        &request::analysis::FORMAT,
        &request::signals::FORMAT,
        &page_crawl::FORMAT,
        &telemetry::FORMAT,
    ];
    FORMATS
}

/// Every source's declaration, each once.
pub fn specs() -> Vec<&'static SourceSpec> {
    let mut out: Vec<&'static SourceSpec> = Vec::new();
    for format in formats() {
        for spec in (format.specs)() {
            if !out
                .iter()
                .any(|s| s.name == spec.name && s.parser == spec.parser)
            {
                out.push(spec);
            }
        }
    }
    out
}

/// The format named `name` (`stage --parser NAME`).
pub fn format(name: &str) -> Option<&'static InputFormat> {
    formats().iter().copied().find(|k| k.name == name)
}

/// The format reading the source `name` with `parser`. Neither is unique
/// alone: a name is shared by one source read two ways (the live clipboard
/// and its lake lane), a parser by sources of one format (mbox, Maildir and
/// Outlook mail).
pub fn format_of_source(name: &str, parser: &str) -> Option<&'static InputFormat> {
    formats().iter().copied().find(|k| {
        (k.specs)()
            .iter()
            .any(|s| s.name == name && s.parser == parser)
    })
}

/// The declaration of the source `spec_name`.
pub fn spec(spec_name: &str) -> Option<&'static SourceSpec> {
    specs().into_iter().find(|s| s.name == spec_name)
}

/// The parser of `binding`, built with the settings it was read with.
pub fn source_for(binding: &Binding) -> Result<Box<dyn Source>, String> {
    let format = format_of_source(&binding.source, &binding.parser).ok_or_else(|| {
        format!(
            "{} with {}: no registered source",
            binding.source, binding.parser
        )
    })?;
    source_in_format(format, binding)
}

pub(crate) fn source_in_format(
    format: &InputFormat,
    binding: &Binding,
) -> Result<Box<dyn Source>, String> {
    let source = (format.source)(binding)?;
    let Some(class) = binding.settings.class else {
        return Ok(source);
    };
    let mut spec = source.spec().clone();
    spec.class = spec.class.max(class);
    Ok(Box::new(ConfiguredSource { source, spec }))
}

struct ConfiguredSource {
    source: Box<dyn Source>,
    spec: SourceSpec,
}

impl Source for ConfiguredSource {
    fn spec(&self) -> &SourceSpec {
        &self.spec
    }

    fn publication_kinds(
        &self,
        context: &sinex_source_core::discovery::DiscoveryContext,
    ) -> &[&'static str] {
        self.source.publication_kinds(context)
    }

    fn drainer<'a>(
        &'a self,
        mut input: sinex_source_core::DrainInput<'a>,
    ) -> Result<
        Box<
            dyn Iterator<
                    Item = Result<sinex_source_core::DrainOutput, sinex_source_core::RecordError>,
                > + Send
                + 'a,
        >,
        sinex_source_core::RecordError,
    > {
        input.class = input.class.max(self.spec.class);
        self.source.drainer(input)
    }
}

/// The binding a material read by `parser` on `host` had, for a material
/// stored without one (written by an outside producer): the source whose
/// parser it is, with only the host known.
pub fn binding_for_parser(parser: &str, host: &str) -> Option<Binding> {
    let spec = specs().into_iter().find(|s| s.parser == parser)?;
    Some(Binding {
        name: String::new(),
        source: spec.name.to_owned(),
        parser: spec.parser.to_owned(),
        input: Default::default(),
        key_input: Default::default(),
        part: None,
        settings: Settings::new(host),
    })
}

#[cfg(all(test, feature = "full"))]
mod tests;

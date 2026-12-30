// Restrict targets and event codes to literals so filtering cannot evaluate
// user expressions. The optional fields block uses Rust identifiers as keys.
#[doc(hidden)]
#[macro_export]
macro_rules! __brew_log {
    ($level:ident, $(target: $target:literal,)? $(event_code: $code:literal,)?
        $({ $($key:ident: $value:expr),* $(,)? },)? $fmt:literal $($rest:tt)*) => {{
        // Keep the static out of the caller's field and message expressions.
        let __brew_site = {
            static SITE: $crate::logging::LogSite = $crate::logging::LogSite::new(
                $crate::logging::Level::$level, $crate::__brew_log!(@target $($target)?));
            &SITE
        };
        if let ::std::option::Option::Some(logger) = $crate::logging::enabled(__brew_site) {
            logger.log($crate::logging::LogRecord {
                level: __brew_site.level, target: __brew_site.target, event_code: $crate::__brew_log!(@code $($code)?),
                fields: ::std::vec![$($($crate::logging::LogField(::std::stringify!($key), ::std::convert::Into::into($value))),*)?],
                message: $crate::logging::LogRecord::message(::std::format_args!($fmt $($rest)*)),
            });
        }
    }};
    (@target) => { ::std::module_path!() };
    (@target $target:literal) => { $target };
    (@code) => { ::std::option::Option::None };
    (@code $code:literal) => { ::std::option::Option::Some($code) };
}

#[doc = "Emit an error record. See [crate::logging] for syntax."]
#[macro_export]
macro_rules! error {
    ($($args:tt)*) => { $crate::__brew_log!(Error, $($args)*) };
}

#[doc = "Emit a warn record. See [crate::logging] for syntax."]
#[macro_export]
macro_rules! warn {
    ($($args:tt)*) => { $crate::__brew_log!(Warn, $($args)*) };
}

#[doc = "Emit an info record. See [crate::logging] for syntax."]
#[macro_export]
macro_rules! info {
    ($($args:tt)*) => { $crate::__brew_log!(Info, $($args)*) };
}

#[doc = "Emit a debug record. See [crate::logging] for syntax."]
#[macro_export]
macro_rules! debug {
    ($($args:tt)*) => { $crate::__brew_log!(Debug, $($args)*) };
}

#[doc = "Emit a trace record. See [crate::logging] for syntax."]
#[macro_export]
macro_rules! trace {
    ($($args:tt)*) => { $crate::__brew_log!(Trace, $($args)*) };
}

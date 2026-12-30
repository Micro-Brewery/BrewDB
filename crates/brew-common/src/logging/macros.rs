// Restrict targets and event codes to literals so filtering cannot evaluate
// user expressions. The optional fields block uses Rust identifiers as keys.
#[doc(hidden)]
#[macro_export]
macro_rules! __brew_log {
    ($level:ident, $(target: $target:literal,)? $(event_code: $code:literal,)?
        $({ $($key:ident: $value:expr),* $(,)? },)? $fmt:literal $($rest:tt)*) => {{
        let target: &str = $crate::__brew_log!(@target $($target)?);
        let level: $crate::logging::Level = $crate::logging::Level::$level;
        if $crate::logging::enabled(level, target) {
            $crate::logging::emit(level, target, $crate::__brew_log!(@code $($code)?),
                ::std::vec![$($($crate::logging::Field::new($crate::__brew_log!(@key $key), $value)),*)?],
                ::std::format!($fmt $($rest)*));
        }
    }};
    (@key query_id) => { compile_error!("query_id is supplied by CurrentThread") };
    (@key task_id) => { compile_error!("task_id is supplied by CurrentThread") };
    (@key worker_id) => { compile_error!("worker_id is supplied by CurrentThread") };
    (@key $key:ident) => { stringify!($key) };
    (@target) => { module_path!() };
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

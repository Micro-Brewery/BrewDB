//! Options collected before a runtime, database, session or query is created.

macro_rules! options {
    ($name:ident) => {
        #[derive(Debug, Clone, Default, PartialEq, Eq)]
        pub struct $name(Vec<(String, String)>);

        impl $name {
            #[must_use]
            pub fn new() -> Self {
                Self::default()
            }

            /// Values are checked against the target registry when the layer is attached.
            #[must_use]
            pub fn with_setting(mut self, key: impl Into<String>, value: impl ToString) -> Self {
                self.0.push((key.into(), value.to_string()));
                self
            }

            pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
                self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
            }
        }
    };
}
options!(GlobalConfig);
options!(DatabaseConfig);
options!(SessionConfig);
options!(QueryConfig);

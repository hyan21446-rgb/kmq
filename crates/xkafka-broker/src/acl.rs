//! Static ACL model: one file of `allow,principal,kind,pattern,operation`
//! rules loaded at startup. Nothing not explicitly allowed passes —
//! including ANONYMOUS (unauthenticated connections) — when a file is
//! present; no file means allow-all (the passthrough default every
//! existing deployment relies on).

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclRule {
    pub principal: String,
    pub kind: Kind,
    /// `*` matches anything, `name*` matches by prefix, else exact.
    pub pattern: String,
    pub operation: Operation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Topic,
    Group,
    Cluster,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Read,
    Write,
    Create,
    Alter,
    Describe,
    /// Matches every operation check.
    All,
}

#[derive(Debug, Clone, Default)]
pub struct AclTable {
    rules: Vec<AclRule>,
}

impl AclTable {
    /// The passthrough default: no file loaded.
    pub fn allow_all() -> Self {
        Self { rules: Vec::new() }
    }

    pub fn is_allow_all(&self) -> bool {
        self.rules.is_empty()
    }

    /// Parse the whole file; `#` lines and blanks skipped. Any malformed
    /// line refuses startup (an operator typo must not silently open or
    /// close the whole system).
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut rules = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let rule = Self::parse_line(line)?;
            rules.push(rule);
        }
        Ok(Self { rules })
    }

    fn parse_line(line: &str) -> Result<AclRule, String> {
        let mut parts = line.split(',');
        let allow = parts.next().unwrap_or_default();
        if allow != "allow" {
            return Err(format!("only 'allow' rules exist, got {allow:?} in {line:?}"));
        }
        let principal = parts.next().ok_or("missing principal")?.to_string();
        let kind = match parts.next().ok_or("missing kind")? {
            "topic" => Kind::Topic,
            "group" => Kind::Group,
            "cluster" => Kind::Cluster,
            other => return Err(format!("unknown kind {other:?}")),
        };
        let pattern = parts.next().ok_or("missing pattern")?.to_string();
        let operation = match parts.next().ok_or("missing operation")? {
            "READ" => Operation::Read,
            "WRITE" => Operation::Write,
            "CREATE" => Operation::Create,
            "ALTER" => Operation::Alter,
            "DESCRIBE" => Operation::Describe,
            "ALL" => Operation::All,
            other => return Err(format!("unknown operation {other:?}")),
        };
        if parts.next().is_some() {
            return Err(format!("extra field in {line:?}"));
        }
        Ok(AclRule { principal, kind, pattern, operation })
    }

    /// The verdict for one (principal, kind, resource, operation).
    pub fn allows(&self, principal: &str, kind: Kind, resource: &str, operation: Operation) -> bool {
        // An empty table (no --acl-file) is allow-all by design.
        if self.rules.is_empty() {
            return true;
        }
        self.rules.iter().any(|rule| {
            (rule.principal == "*" || rule.principal == principal)
                && rule.kind == kind
                && pattern_matches(&rule.pattern, resource)
                && operation_implies(rule.operation, operation)
        })
    }
}

/// Grant-to-want implication. ALL covers everything; and any of
/// READ/WRITE/CREATE/ALTER implies DESCRIBE — in xkafka, if a principal
/// may operate on a resource it may also see it in discovery responses
/// (real Kafka demands a separate DESCRIBE grant; that split surprises
/// operators more than it protects, deviation noted in the docs).
fn operation_implies(grant: Operation, want: Operation) -> bool {
    grant == Operation::All
        || grant == want
        || (want == Operation::Describe
            && matches!(grant, Operation::Read | Operation::Write | Operation::Create | Operation::Alter))
}

fn pattern_matches(pattern: &str, resource: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return resource.starts_with(prefix);
    }
    pattern == resource
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> AclTable {
        AclTable::parse(
            "# comment line\nallow,alice,topic,orders,WRITE\nallow,alice,topic,audit-*,READ\nallow,bob,group,*,READ\nallow,ops,cluster,*,ALTER\nallow,reader,topic,*,READ\n",
        )
        .unwrap()
    }

    #[test]
    fn empty_table_is_allow_all() {
        let table = AclTable::allow_all();
        assert!(table.allows("anyone", Kind::Topic, "anything", Operation::Write));
        assert!(table.is_allow_all());
    }

    #[test]
    fn exact_prefix_and_wildcard_matching() {
        let table = table();
        assert!(table.allows("alice", Kind::Topic, "orders", Operation::Write));
        // WRITE on anything else: no.
        assert!(!table.allows("alice", Kind::Topic, "other", Operation::Write));
        // Prefix read.
        assert!(table.allows("alice", Kind::Topic, "audit-2026", Operation::Read));
        assert!(!table.allows("alice", Kind::Topic, "audited", Operation::Read));
        // Group wildcard for bob.
        assert!(table.allows("bob", Kind::Group, "cg-1", Operation::Read));
        assert!(!table.allows("bob", Kind::Topic, "orders", Operation::Read));
        // Cluster wildcard + ALTER.
        assert!(table.allows("ops", Kind::Cluster, "*", Operation::Alter));
        assert!(!table.allows("ops", Kind::Cluster, "*", Operation::Read));
        // Topic-wide READ.
        assert!(table.allows("reader", Kind::Topic, "whatever", Operation::Read));
    }

    #[test]
    fn operating_grants_imply_describe() {
        let table = AclTable::parse("allow,w,topic,t,WRITE\nallow,r,topic,t,READ\nallow,a,cluster,*,ALTER\n").unwrap();
        assert!(table.allows("w", Kind::Topic, "t", Operation::Describe));
        assert!(table.allows("r", Kind::Topic, "t", Operation::Describe));
        assert!(table.allows("a", Kind::Cluster, "*", Operation::Describe));
        // Not the other way around.
        let desc_only = AclTable::parse("allow,d,topic,t,DESCRIBE\n").unwrap();
        assert!(!desc_only.allows("d", Kind::Topic, "t", Operation::Write));
    }

    #[test]
    fn unlisted_principal_is_denied() {
        let table = table();
        assert!(!table.allows("mallory", Kind::Topic, "orders", Operation::Write));
        assert!(!table.allows("ANONYMOUS", Kind::Topic, "orders", Operation::Read));
    }

    #[test]
    fn malformed_lines_refuse_startup() {
        assert!(AclTable::parse("deny,alice,topic,orders,WRITE").is_err());
        assert!(AclTable::parse("allow,alice,queue,orders,WRITE").is_err());
        assert!(AclTable::parse("allow,alice,topic,orders,BURN").is_err());
        assert!(AclTable::parse("allow,alice,topic,orders").is_err());
        assert!(AclTable::parse("allow,alice,topic,orders,WRITE,extra").is_err());
    }
}

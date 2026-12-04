pub const REQUIRED_RESOURCES: [&str; 23] = [
    "Empresas0.zip",
    "Empresas1.zip",
    "Empresas2.zip",
    "Empresas3.zip",
    "Empresas4.zip",
    "Empresas5.zip",
    "Empresas6.zip",
    "Empresas7.zip",
    "Empresas8.zip",
    "Empresas9.zip",
    "Estabelecimentos0.zip",
    "Estabelecimentos1.zip",
    "Estabelecimentos2.zip",
    "Estabelecimentos3.zip",
    "Estabelecimentos4.zip",
    "Estabelecimentos5.zip",
    "Estabelecimentos6.zip",
    "Estabelecimentos7.zip",
    "Estabelecimentos8.zip",
    "Estabelecimentos9.zip",
    "Cnaes.zip",
    "Municipios.zip",
    "Naturezas.zip",
];

pub fn is_valid_cnpj_root(value: &str) -> bool {
    value.len() == 8 && value.bytes().all(is_cnpj_alphanumeric_byte)
}

pub fn is_valid_cnpj_order(value: &str) -> bool {
    value.len() == 4 && value.bytes().all(is_cnpj_alphanumeric_byte)
}

pub fn is_valid_cnpj14(value: &str) -> bool {
    let Some((body, verifier)) = value.as_bytes().split_at_checked(12) else {
        return false;
    };
    body.len() == 12
        && verifier.len() == 2
        && body.iter().copied().all(is_cnpj_alphanumeric_byte)
        && verifier.iter().all(u8::is_ascii_digit)
}

fn is_cnpj_alphanumeric_byte(byte: u8) -> bool {
    byte.is_ascii_digit() || byte.is_ascii_uppercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_numeric_and_alphanumeric_cnpj_without_losing_leading_zeroes() {
        assert!(is_valid_cnpj14("00000001000101"));
        assert!(is_valid_cnpj14("00000000E08G12"));
        assert!(!is_valid_cnpj14("00000000E08G1A"));
        assert!(!is_valid_cnpj14("00000000e08g12"));
        assert!(!is_valid_cnpj14("0000000100010"));
        assert!(!is_valid_cnpj14("000000010001010"));
        assert!(is_valid_cnpj_root("0000000A"));
        assert!(!is_valid_cnpj_root("0000000a"));
        assert!(!is_valid_cnpj_root("0000000"));
        assert!(is_valid_cnpj_order("E08G"));
        assert!(!is_valid_cnpj_order("E08g"));
    }

    #[test]
    fn resource_names_must_belong_to_the_required_allowlist() {
        for name in REQUIRED_RESOURCES {
            assert_eq!(ResourceName::parse(name).unwrap().as_str(), name);
        }

        for name in ["unknown.zip", "../Empresas0.zip", "Estabelecimentos00.zip"] {
            assert!(ResourceName::parse(name).is_err(), "accepted {name}");
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Manifest {
    pub publication: String,
    pub folder_url: String,
    pub discovered_at: String,
    pub version: u32,
    pub resources: Vec<RemoteResource>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RemoteResource {
    pub name: String,
    pub url: String,
    pub content_length: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceName(String);

impl ResourceName {
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        if REQUIRED_RESOURCES.contains(&value) {
            return Ok(Self(value.to_owned()));
        }
        anyhow::bail!("resource is not in the required CNPJ allowlist: {value}")
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

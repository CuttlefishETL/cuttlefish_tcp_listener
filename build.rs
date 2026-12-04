use std::env;
use std::fs;
use std::path::PathBuf;

const WANTED_KEYS: &str = "plugin_api_version,core_version";

fn main() {
    // Путь к файлу-счётчику в директории проекта
    let manifest_dir = env::var("CARGO_MANIFEST_DIR").unwrap();
    let nr_path = PathBuf::from(manifest_dir).join("build_nr.txt");

    // Сообщаем Cargo, что нужно перезапустить build.rs при изменении файла
    println!("cargo:rerun-if-changed={}", nr_path.display());

    // Читаем текущее значение, по умолчанию 0
    let current: u64 = fs::read_to_string(&nr_path)
        .unwrap_or_default()
        .trim()
        .parse()
        .unwrap_or(0);

    let next = current + 1;
    fs::write(&nr_path, next.to_string()).expect("Не удалось записать build_nr.txt");

    // Передаём номер сборки в код как переменную окружения BUILD_NUMBER
    println!("cargo:rustc-env=BUILD_NUMBER={}", next);

    // Перечисляй нужные ключи Cargo.toml через запятую.
    // Каждый найденный ключ пробрасывается как CARGO_<KEY_UPPERCASE>.

   let wanted: Vec<&str> = WANTED_KEYS
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();

    let manifest = include_str!("Cargo.toml");

    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let Some((key, val)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if !wanted.iter().any(|w| *w == key) {
            continue;
        }
        let val = val.trim().trim_matches('"');
        if val.is_empty() {
            continue;
        }
        let env_name = format!("CARGO_{}", key.to_uppercase());
        println!("cargo:rustc-env={}={}", env_name, val);
    }

}

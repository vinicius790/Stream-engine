//! Executor de propriedades: gera casos, detecta falhas e encolhe o contra-exemplo.

use std::fmt::Debug;
use std::panic::{catch_unwind, AssertUnwindSafe};

use super::error::{Result, TestkitError};
use super::generator::{Gen, Tree};
use super::rng::{mix_seed, Rng};

/// Configuração do executor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Número de casos aleatórios a executar (deve ser maior que zero).
    pub cases: usize,
    /// Semente base; o caso `i` usa `mix_seed(seed, i)`.
    pub seed: u64,
    /// Máximo de avaliações da propriedade durante o shrinking.
    pub max_shrink_steps: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            cases: 100,
            seed: 0x5EED,
            max_shrink_steps: 1000,
        }
    }
}

impl Config {
    /// Configuração para repetir exatamente um caso a partir da sua semente.
    pub fn replay(case_seed: u64) -> Self {
        Config {
            cases: 1,
            seed: case_seed,
            ..Config::default()
        }
    }

    /// Valida a configuração.
    pub fn validate(&self) -> Result<()> {
        if self.cases == 0 {
            return Err(TestkitError::InvalidConfig("cases deve ser > 0".into()));
        }
        Ok(())
    }
}

/// Falha encontrada, já encolhida.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure<T> {
    /// Valor original que falsificou a propriedade.
    pub original: T,
    /// Contra-exemplo mínimo encontrado.
    pub minimal: T,
    /// Mensagem da falha do contra-exemplo mínimo.
    pub message: String,
    /// Avaliações da propriedade gastas no shrinking.
    pub shrink_steps: usize,
    /// Quantos passos de shrink foram aceitos.
    pub shrinks_accepted: usize,
    /// Índice (base 0) do caso que falhou.
    pub case_index: usize,
    /// Semente do caso: `Config::replay(case_seed)` reproduz o `original`.
    pub case_seed: u64,
}

/// Relatório de uma execução.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckReport<T> {
    /// Casos executados (inclui o que falhou).
    pub cases_run: usize,
    /// Semente base usada.
    pub seed: u64,
    /// Falha encontrada, se houver.
    pub failure: Option<Failure<T>>,
}

impl<T> CheckReport<T> {
    /// `true` quando nenhuma falha foi encontrada.
    pub fn is_ok(&self) -> bool {
        self.failure.is_none()
    }
}

impl<T: Debug> CheckReport<T> {
    /// Descrição legível, com a semente para repetição.
    pub fn describe(&self) -> String {
        match &self.failure {
            None => format!("ok: {} casos (seed {})", self.cases_run, self.seed),
            Some(f) => format!(
                "falhou no caso {} de {} (seed {}, case_seed {}): mínimo {:?} (original {:?}); \
                 {} avaliações de shrink, {} aceitas; motivo: {}",
                f.case_index,
                self.cases_run,
                self.seed,
                f.case_seed,
                f.minimal,
                f.original,
                f.shrink_steps,
                f.shrinks_accepted,
                f.message
            ),
        }
    }

    /// Converte o relatório em `Result`: falha vira [`TestkitError::PropertyFailed`].
    pub fn into_result(self) -> Result<()> {
        if self.failure.is_some() {
            Err(TestkitError::PropertyFailed(self.describe()))
        } else {
            Ok(())
        }
    }
}

/// Avalia a propriedade capturando pânicos; `Some(msg)` indica falha.
fn evaluate<T, P>(prop: &P, value: &T) -> Option<String>
where
    P: Fn(&T) -> std::result::Result<(), String>,
{
    match catch_unwind(AssertUnwindSafe(|| prop(value))) {
        Ok(Ok(())) => None,
        Ok(Err(msg)) => Some(msg),
        Err(payload) => {
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "pânico sem mensagem".to_string()
            };
            Some(format!("pânico: {msg}"))
        }
    }
}

/// Encolhimento guloso: aceita o primeiro filho que ainda falha e recomeça dele.
fn shrink<T, P>(
    root: Tree<T>,
    message: String,
    prop: &P,
    max_steps: usize,
) -> (T, String, usize, usize)
where
    T: Send + Sync + 'static,
    P: Fn(&T) -> std::result::Result<(), String>,
{
    let mut current = root;
    let mut msg = message;
    let mut evals = 0usize;
    let mut accepted = 0usize;
    'outer: loop {
        for child in current.children() {
            if evals >= max_steps {
                break 'outer;
            }
            evals += 1;
            if let Some(m) = evaluate(prop, child.value()) {
                current = child;
                msg = m;
                accepted += 1;
                continue 'outer;
            }
        }
        break;
    }
    (current.into_value(), msg, evals, accepted)
}

/// Executa a propriedade `prop` (que devolve `Err(motivo)` ao falhar) sobre `config.cases`
/// valores de `gen`. Pânicos na propriedade contam como falha.
///
/// Erros de geração (filtro esgotado, intervalo inválido...) são propagados como `Err`.
pub fn check_result<T, P>(config: &Config, gen: &Gen<T>, prop: P) -> Result<CheckReport<T>>
where
    T: Clone + Send + Sync + 'static,
    P: Fn(&T) -> std::result::Result<(), String>,
{
    config.validate()?;
    for i in 0..config.cases {
        let case_seed = mix_seed(config.seed, i as u64);
        let mut rng = Rng::new(case_seed);
        let tree = gen.generate(&mut rng)?;
        if let Some(message) = evaluate(&prop, tree.value()) {
            let original = tree.value().clone();
            let (minimal, message, shrink_steps, shrinks_accepted) =
                shrink(tree, message, &prop, config.max_shrink_steps);
            return Ok(CheckReport {
                cases_run: i + 1,
                seed: config.seed,
                failure: Some(Failure {
                    original,
                    minimal,
                    message,
                    shrink_steps,
                    shrinks_accepted,
                    case_index: i,
                    case_seed,
                }),
            });
        }
    }
    Ok(CheckReport {
        cases_run: config.cases,
        seed: config.seed,
        failure: None,
    })
}

/// Como [`check_result`], para propriedades que devolvem `bool` (`false` = falha).
pub fn check<T, P>(config: &Config, gen: &Gen<T>, prop: P) -> Result<CheckReport<T>>
where
    T: Clone + Send + Sync + 'static,
    P: Fn(&T) -> bool,
{
    check_result(config, gen, |v| {
        if prop(v) {
            Ok(())
        } else {
            Err("a propriedade devolveu false".to_string())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::super::generator::{int_range, string_from, usize_range};
    use super::*;

    fn cfg() -> Config {
        Config {
            cases: 200,
            seed: 1,
            max_shrink_steps: 10_000,
        }
    }

    #[test]
    fn passing_property_reports_ok() {
        let r = check(&cfg(), &int_range(0, 10), |x| *x <= 10).unwrap();
        assert!(r.is_ok());
        assert_eq!(r.cases_run, 200);
        assert!(r.describe().starts_with("ok"));
        assert!(r.into_result().is_ok());
    }

    #[test]
    fn int_shrinks_to_exact_threshold() {
        let r = check(&cfg(), &int_range(0, 1000), |x| *x < 100).unwrap();
        let f = r.failure.unwrap();
        assert_eq!(f.minimal, 100);
        assert!(f.original >= 100);
        assert!(f.shrinks_accepted >= 1);
    }

    #[test]
    fn negative_ints_shrink_toward_zero() {
        let r = check(&cfg(), &int_range(-1000, 1000), |x| *x > -50).unwrap();
        assert_eq!(r.failure.unwrap().minimal, -50);
    }

    #[test]
    fn vec_shrinks_to_single_offending_element() {
        let g = int_range(0, 100).vec(0, 20);
        let r = check(&cfg(), &g, |v| v.iter().all(|x| *x < 50)).unwrap();
        assert_eq!(r.failure.unwrap().minimal, vec![50]);
    }

    #[test]
    fn vec_shrinks_to_minimal_length_of_zeros() {
        let g = int_range(0, 9).vec(0, 30);
        let r = check(&cfg(), &g, |v| v.len() <= 5).unwrap();
        assert_eq!(r.failure.unwrap().minimal, vec![0; 6]);
    }

    #[test]
    fn string_shrinks_to_single_char() {
        let g = string_from("abz", 0, 10);
        let r = check(&cfg(), &g, |s| !s.contains('z')).unwrap();
        assert_eq!(r.failure.unwrap().minimal, "z");
    }

    #[test]
    fn tuple_shrinks_to_boundary() {
        let g = int_range(0, 100).zip(int_range(0, 100));
        let r = check(&cfg(), &g, |(a, b)| a + b < 50).unwrap();
        let (a, b) = r.failure.unwrap().minimal;
        assert_eq!(a + b, 50);
    }

    #[test]
    fn mapped_generator_shrinks_through_map() {
        let g = int_range(0, 500).map(|x| x * 3);
        let r = check(&cfg(), &g, |x| *x < 300).unwrap();
        assert_eq!(r.failure.unwrap().minimal, 300);
    }

    #[test]
    fn filtered_generator_respects_filter_while_shrinking() {
        let g = int_range(0, 1000).filter(100, |x| x % 2 == 0);
        let r = check(&cfg(), &g, |x| *x < 100).unwrap();
        let m = r.failure.unwrap().minimal;
        assert!(m % 2 == 0 && m >= 100);
    }

    #[test]
    fn same_seed_same_report_and_replay() {
        let g = int_range(0, 1000).vec(0, 10);
        let prop = |v: &Vec<i64>| v.iter().sum::<i64>() < 300;
        let a = check(&cfg(), &g, prop).unwrap();
        let b = check(&cfg(), &g, prop).unwrap();
        assert_eq!(a, b);
        let f = a.failure.unwrap();
        let replay = check(&Config::replay(f.case_seed), &g, prop).unwrap();
        let rf = replay.failure.unwrap();
        assert_eq!(rf.original, f.original);
        assert_eq!(rf.minimal, f.minimal);
        assert_eq!(replay.cases_run, 1);
    }

    #[test]
    fn panics_are_failures() {
        let r = check_result(&cfg(), &int_range(0, 100), |x| {
            assert!(*x < 10, "valor grande {x}");
            Ok(())
        })
        .unwrap();
        let f = r.failure.unwrap();
        assert_eq!(f.minimal, 10);
        assert!(f.message.contains("pânico"));
    }

    #[test]
    fn check_result_carries_message() {
        let r = check_result(&cfg(), &int_range(0, 100), |x| {
            if *x >= 7 {
                Err(format!("{x} >= 7"))
            } else {
                Ok(())
            }
        })
        .unwrap();
        let f = r.failure.clone().unwrap();
        assert_eq!(f.minimal, 7);
        assert_eq!(f.message, "7 >= 7");
        assert!(r.describe().contains("case_seed"));
        assert!(matches!(
            r.into_result(),
            Err(TestkitError::PropertyFailed(_))
        ));
    }

    #[test]
    fn shrink_budget_is_respected() {
        let c = Config {
            max_shrink_steps: 2,
            ..cfg()
        };
        let r = check(&c, &int_range(0, 1_000_000), |x| *x < 10).unwrap();
        assert!(r.failure.unwrap().shrink_steps <= 2);
        let c0 = Config {
            max_shrink_steps: 0,
            ..cfg()
        };
        let r = check(&c0, &int_range(0, 100), |x| *x < 10).unwrap();
        let f = r.failure.unwrap();
        assert_eq!(f.original, f.minimal);
        assert_eq!(f.shrink_steps, 0);
    }

    #[test]
    fn invalid_config_and_generation_errors() {
        let bad = Config {
            cases: 0,
            ..Config::default()
        };
        assert!(matches!(
            check(&bad, &int_range(0, 1), |_| true),
            Err(TestkitError::InvalidConfig(_))
        ));
        let g = int_range(0, 5).filter(2, |x| *x > 99);
        assert!(matches!(
            check(&cfg(), &g, |_| true),
            Err(TestkitError::FilterExhausted { .. })
        ));
        assert!(check(&cfg(), &int_range(5, 1), |_| true).is_err());
    }

    #[test]
    fn usize_vec_sorted_property_holds() {
        let g = usize_range(0, 50).vec(0, 15);
        let r = check(&cfg(), &g, |v| {
            let mut s = v.clone();
            s.sort_unstable();
            s.windows(2).all(|w| w[0] <= w[1])
        })
        .unwrap();
        assert!(r.is_ok());
    }

    #[test]
    fn error_display_and_eq() {
        let e = TestkitError::InvalidRange { lo: 3, hi: 1 };
        assert_eq!(e.clone(), e);
        assert_ne!(e, TestkitError::EmptyChoice);
        assert!(TestkitError::Io("x".into()).to_string().contains('x'));
    }
}

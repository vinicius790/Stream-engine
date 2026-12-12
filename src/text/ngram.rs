//! N-gramas de palavras e de caracteres.
//!
//! As funções são puras: a saída tem no máximo tantos elementos quanto a
//! entrada (para um `n`), então o uso de memória é proporcional ao texto que o
//! chamador já mantém. Para limitar o custo, limite antes o documento (ver
//! `TokenizerConfig::max_tokens`).

use super::error::{Result, TextError};

fn check_n(n: usize) -> Result<()> {
    if n == 0 {
        Err(TextError::InvalidArgument("n deve ser >= 1".into()))
    } else {
        Ok(())
    }
}

/// N-gramas de palavras: janelas de `n` tokens consecutivos unidas por espaço.
///
/// Se há menos de `n` tokens, devolve vetor vazio.
///
/// # Erros
///
/// `InvalidArgument` se `n == 0`.
///
/// ```text
/// word_ngrams(&["a", "b", "c"], 2)? == ["a b", "b c"]
/// ```
pub fn word_ngrams<S: AsRef<str>>(tokens: &[S], n: usize) -> Result<Vec<String>> {
    check_n(n)?;
    if tokens.len() < n {
        return Ok(Vec::new());
    }
    Ok(tokens
        .windows(n)
        .map(|w| {
            let mut s = String::new();
            for (i, t) in w.iter().enumerate() {
                if i > 0 {
                    s.push(' ');
                }
                s.push_str(t.as_ref());
            }
            s
        })
        .collect())
}

/// N-gramas de palavras para todo `n` em `min_n..=max_n` (concatenados em
/// ordem crescente de `n`).
///
/// # Erros
///
/// `InvalidArgument` se `min_n == 0` ou `min_n > max_n`.
pub fn word_ngrams_range<S: AsRef<str>>(
    tokens: &[S],
    min_n: usize,
    max_n: usize,
) -> Result<Vec<String>> {
    check_n(min_n)?;
    if min_n > max_n {
        return Err(TextError::InvalidArgument(
            "min_n não pode exceder max_n".into(),
        ));
    }
    let mut out = Vec::new();
    for n in min_n..=max_n {
        if tokens.len() < n {
            break;
        }
        out.extend(word_ngrams(tokens, n)?);
    }
    Ok(out)
}

/// N-gramas de caracteres (pontos de código Unicode) de `text`.
///
/// Não normaliza o texto; combine com `Tokenizer::normalize` para ignorar
/// caixa e pontuação. Se `text` tem menos de `n` caracteres, devolve vazio.
///
/// # Erros
///
/// `InvalidArgument` se `n == 0`.
///
/// ```text
/// char_ngrams("café", 2)? == ["ca", "af", "fé"]
/// ```
pub fn char_ngrams(text: &str, n: usize) -> Result<Vec<String>> {
    check_n(n)?;
    let chars: Vec<char> = text.chars().collect();
    if chars.len() < n {
        return Ok(Vec::new());
    }
    Ok(chars.windows(n).map(|w| w.iter().collect()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bigramas_e_trigramas_de_palavras() {
        let t = ["a", "b", "c", "d"];
        assert_eq!(word_ngrams(&t, 2).unwrap(), vec!["a b", "b c", "c d"]);
        assert_eq!(word_ngrams(&t, 3).unwrap(), vec!["a b c", "b c d"]);
        assert_eq!(word_ngrams(&t, 1).unwrap(), vec!["a", "b", "c", "d"]);
        assert_eq!(word_ngrams(&t, 4).unwrap(), vec!["a b c d"]);
    }

    #[test]
    fn n_maior_que_entrada_ou_zero() {
        let t = ["a", "b"];
        assert!(word_ngrams(&t, 3).unwrap().is_empty());
        assert!(word_ngrams::<&str>(&[], 1).unwrap().is_empty());
        assert!(matches!(
            word_ngrams(&t, 0),
            Err(TextError::InvalidArgument(_))
        ));
    }

    #[test]
    fn aceita_strings_owned() {
        let t = vec!["x".to_string(), "y".to_string()];
        assert_eq!(word_ngrams(&t, 2).unwrap(), vec!["x y"]);
    }

    #[test]
    fn faixa_de_ngramas() {
        let t = ["a", "b", "c"];
        assert_eq!(
            word_ngrams_range(&t, 1, 2).unwrap(),
            vec!["a", "b", "c", "a b", "b c"]
        );
        // max_n acima do tamanho é truncado silenciosamente.
        assert_eq!(word_ngrams_range(&t, 3, 9).unwrap(), vec!["a b c"]);
        assert!(word_ngrams_range(&t, 2, 1).is_err());
        assert!(word_ngrams_range(&t, 0, 1).is_err());
    }

    #[test]
    fn ngramas_de_caracteres_unicode() {
        assert_eq!(char_ngrams("café", 2).unwrap(), vec!["ca", "af", "fé"]);
        assert_eq!(char_ngrams("日本語", 1).unwrap(), vec!["日", "本", "語"]);
        assert_eq!(char_ngrams("ab", 2).unwrap(), vec!["ab"]);
    }

    #[test]
    fn ngramas_de_caracteres_bordas() {
        assert!(char_ngrams("ab", 3).unwrap().is_empty());
        assert!(char_ngrams("", 1).unwrap().is_empty());
        assert!(char_ngrams("abc", 0).is_err());
    }

    #[test]
    fn quantidade_de_ngramas() {
        let s = "abcdefghij";
        for n in 1..=10 {
            assert_eq!(char_ngrams(s, n).unwrap().len(), 10 - n + 1);
        }
    }
}

//! Testes de integração do módulo `text`.

use std::collections::BTreeSet;

use stream_engine::text::{
    char_ngrams, cosine_similarity, hamming_distance, jaccard_exact, word_ngrams, LshConfig,
    LshIndex, MinHasher, SimHashIndex, SimHasher, StreamingTfIdf, TextError, TfIdfConfig,
    Tokenizer, TokenizerConfig, TrendingConfig, TrendingTerms, STOPWORDS_PT,
};

fn lcg(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state >> 33
}

/// Conjunto de `n` características "w<i>" a partir de `inicio`.
fn conjunto(inicio: usize, n: usize) -> Vec<String> {
    (inicio..inicio + n).map(|i| format!("w{i}")).collect()
}

#[test]
fn minhash_estima_jaccard_dentro_do_erro_documentado() {
    let h = MinHasher::new(512, 7).unwrap();
    let tol = 5.0 * h.std_error_bound();
    let n = 300;
    for compartilhados in [0usize, 30, 90, 150, 210, 270, 300] {
        let a = conjunto(0, n);
        let b = conjunto(n - compartilhados, n);
        let exato = jaccard_exact(&a, &b);
        let est = h.signature(&a).jaccard(&h.signature(&b)).unwrap();
        assert!(
            (est - exato).abs() <= tol,
            "compartilhados {compartilhados}: exato {exato:.3}, estimado {est:.3}, tol {tol:.3}"
        );
    }
}

#[test]
fn minhash_de_textos_com_shingles_aproxima_o_jaccard_dos_shingles() {
    let tok = Tokenizer::default();
    let h = MinHasher::new(512, 99).unwrap();
    let tol = 5.0 * h.std_error_bound();
    let mut s = 5u64;
    let base: Vec<String> = (0..300)
        .map(|_| format!("t{}", lcg(&mut s) % 5000))
        .collect();
    let mut outro = base.clone();
    for (i, t) in outro.iter_mut().enumerate() {
        if i % 4 == 0 {
            *t = format!("novo{i}");
        }
    }
    let (ta, tb) = (base.join(" "), outro.join(" "));
    let ga = word_ngrams(&tok.tokenize(&ta), 3).unwrap();
    let gb = word_ngrams(&tok.tokenize(&tb), 3).unwrap();
    let exato = jaccard_exact(&ga, &gb);
    let est = h
        .text_signature(&tok, &ta, 3)
        .unwrap()
        .jaccard(&h.text_signature(&tok, &tb, 3).unwrap())
        .unwrap();
    assert!(
        (est - exato).abs() <= tol,
        "exato {exato:.3}, estimado {est:.3}"
    );
}

#[test]
fn lsh_encontra_quase_duplicatas_e_nao_acha_documentos_distintos() {
    let cfg = LshConfig::for_threshold(128, 11, 0.7, 1000).unwrap();
    let mut idx = LshIndex::new(cfg).unwrap();
    let h = idx.hasher().clone();
    let n = 400;
    // 40 documentos-base disjuntos; cada um ganha uma variante com Jaccard ~0,95.
    for d in 0..40usize {
        let base = conjunto(d * 10_000, n);
        idx.insert(d as u64, h.signature(&base)).unwrap();
    }
    let mut achados = 0;
    for d in 0..40usize {
        let mut var = conjunto(d * 10_000, n);
        for (i, v) in var.iter_mut().enumerate().take(10) {
            *v = format!("var{d}_{i}");
        }
        let exato = jaccard_exact(&conjunto(d * 10_000, n), &var);
        assert!(exato > 0.94);
        let m = idx.query(&h.signature(&var), 0.8).unwrap();
        assert!(!m.is_empty(), "variante {d} não encontrada");
        assert_eq!(m[0].id, d as u64);
        assert!((m[0].jaccard - exato).abs() <= 5.0 * h.std_error_bound());
        achados += 1;
    }
    assert_eq!(achados, 40);
    // Documentos sem relação não geram candidatos.
    for d in 0..10usize {
        let novo = conjunto(1_000_000 + d * 10_000, n);
        assert!(idx.candidates(&h.signature(&novo)).unwrap().is_empty());
    }
}

#[test]
fn lsh_deduplica_um_fluxo() {
    let mut idx = LshIndex::new(LshConfig {
        max_items: 50,
        evict_oldest: true,
        ..LshConfig::default()
    })
    .unwrap();
    let h = idx.hasher().clone();
    let mut unicos = 0;
    for i in 0..100usize {
        // Cada documento aparece duas vezes seguidas (a segunda com 1 troca).
        let grupo = i / 2;
        let mut doc = conjunto(grupo * 1000, 200);
        if i % 2 == 1 {
            doc[0] = "alterado".to_string();
        }
        if idx
            .check_and_insert(i as u64, h.signature(&doc), 0.8)
            .unwrap()
            .is_none()
        {
            unicos += 1;
        }
    }
    assert_eq!(unicos, 50);
    assert!(idx.len() <= 50);
}

#[test]
fn lsh_rejeita_assinatura_de_outra_familia() {
    let mut idx = LshIndex::new(LshConfig::default()).unwrap();
    let outra = MinHasher::new(128, 777).unwrap().signature(["a"]);
    assert!(matches!(
        idx.insert(1, outra),
        Err(TextError::SeedMismatch { .. })
    ));
}

#[test]
fn simhash_separa_quase_duplicatas_de_textos_sem_relacao() {
    let tok = Tokenizer::default();
    let s = SimHasher::new(2024);
    let gera = |p: &str| -> Vec<String> { (0..250).map(|i| format!("{p}{i}")).collect() };
    let a = gera("alfa");
    let mut a2 = a.clone();
    a2[10] = "troca1".into();
    a2[20] = "troca2".into();
    let b = gera("beta");
    let fa = s.fingerprint_text(&tok, &a.join(" "));
    let fa2 = s.fingerprint_text(&tok, &a2.join(" "));
    let fb = s.fingerprint_text(&tok, &b.join(" "));
    assert!(hamming_distance(fa.bits(), fa2.bits()) <= 16);
    assert!(hamming_distance(fa.bits(), fb.bits()) >= 14);

    let mut idx = SimHashIndex::new(8, 10).unwrap();
    idx.insert(1, fa).unwrap();
    idx.insert(2, fb).unwrap();
    let r = idx.query(fa2, 8).unwrap();
    assert!(r.iter().any(|m| m.id == 1));
}

#[test]
fn tfidf_com_vocabulario_limitado_em_fluxo() {
    let tok =
        Tokenizer::new(TokenizerConfig::default().with_stopwords(STOPWORDS_PT.iter().copied()))
            .unwrap();
    let mut m = StreamingTfIdf::new(
        tok,
        TfIdfConfig {
            max_vocab: 200,
            l2_normalize: true,
        },
    )
    .unwrap();
    let mut s = 1u64;
    for i in 0..2000 {
        let texto = format!(
            "o servidor processa eventos termo{} e ruido{} do fluxo",
            lcg(&mut s) % 50,
            lcg(&mut s) % 100_000 + i
        );
        m.add_document(&texto);
        assert!(m.vocab_len() <= 200 + 16);
    }
    assert!(m.vocab_len() <= 200);
    assert!(m.evicted_total() > 0);
    assert_eq!(m.df("servidor"), 2000);
    let v1 = m.vectorize("servidor processa eventos termo3");
    let v2 = m.vectorize("servidor processa eventos termo3");
    assert!((cosine_similarity(&v1, &v2) - 1.0).abs() < 1e-9);
    // Termo raro pesa mais que termo onipresente.
    assert!(m.idf("termo3") > m.idf("servidor"));
}

#[test]
fn trending_detecta_rajada_contra_a_linha_de_base() {
    let mut t = TrendingTerms::new(TrendingConfig::default()).unwrap();
    let fim = 14_400i64 * 60;
    for i in 0..14_400i64 {
        t.observe("rotina", i * 60);
        t.observe("eleicao", i * 60);
    }
    for i in 0..600i64 {
        t.observe("eleicao", fim + i * 6);
    }
    for i in 0..60i64 {
        t.observe("rotina", fim + i * 60);
    }
    let now = fim + 3600;
    let top = t.top_bursting(now, 2);
    assert_eq!(top[0].term, "eleicao");
    assert!(top[0].burst > 3.0);
    assert!(t.burst("rotina", now).unwrap() < 1.5);
}

#[test]
fn ngramas_e_tokenizacao_integrados() {
    let tok = Tokenizer::default();
    let toks = tok.tokenize("Café com Leite, café com pão!");
    assert_eq!(toks, vec!["café", "com", "leite", "café", "com", "pão"]);
    let bi: BTreeSet<String> = word_ngrams(&toks, 2).unwrap().into_iter().collect();
    assert!(bi.contains("café com"));
    assert_eq!(bi.len(), 4);
    assert_eq!(char_ngrams("pão", 2).unwrap(), vec!["pã", "ão"]);
}

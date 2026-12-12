//! Demonstração do módulo `text`: TF-IDF, termos em alta, MinHash/LSH e SimHash.

use stream_engine::text::{
    jaccard_exact, word_ngrams, LshConfig, LshIndex, SimHashIndex, SimHasher, StreamingTfIdf,
    TfIdfConfig, Tokenizer, TokenizerConfig, TrendingConfig, TrendingTerms, STOPWORDS_PT,
};

fn main() {
    let tok =
        Tokenizer::new(TokenizerConfig::default().with_stopwords(STOPWORDS_PT.iter().copied()))
            .expect("config válida");

    // TF-IDF com vocabulário limitado.
    let mut tfidf = StreamingTfIdf::new(
        tok.clone(),
        TfIdfConfig {
            max_vocab: 50,
            l2_normalize: true,
        },
    )
    .expect("config válida");
    let docs = [
        "O motor de streaming processa eventos em tempo real",
        "Eventos atrasados chegam depois da marca d'água",
        "O checkpoint garante exatamente-uma-vez no streaming",
        "Mercado de ações sobe com dados de inflação",
    ];
    for d in docs {
        tfidf.add_document(d);
    }
    println!("== TF-IDF ==");
    println!(
        "docs={} vocabulário={} descartados={}",
        tfidf.docs(),
        tfidf.vocab_len(),
        tfidf.evicted_total()
    );
    for t in tfidf.top_terms(docs[3], 3) {
        println!("  {:<10} {:.3}", t.term, t.weight);
    }

    // Termos em alta.
    println!("== Termos em alta ==");
    let mut tr = TrendingTerms::new(TrendingConfig::default()).expect("config válida");
    let fim = 3 * 86_400i64;
    for i in 0..(fim / 60) {
        tr.observe("clima", i * 60);
        tr.observe("eleicao", i * 60);
    }
    for i in 0..600i64 {
        tr.observe("eleicao", fim + i * 6);
    }
    let now = fim + 3600;
    for t in tr.top_bursting(now, 3) {
        println!(
            "  {:<8} burst={:.2} taxa={:.1}/meia-vida base={:.1}",
            t.term, t.burst, t.rate, t.baseline
        );
    }

    // MinHash + LSH.
    println!("== MinHash/LSH ==");
    let cfg = LshConfig::for_threshold(128, 42, 0.7, 1000).expect("config válida");
    println!(
        "bandas={} linhas={} limiar~{:.2}",
        cfg.bands,
        cfg.rows(),
        cfg.threshold()
    );
    let mut lsh = LshIndex::new(cfg).expect("config válida");
    let hasher = lsh.hasher().clone();
    let original = "o motor de streaming processa milhões de eventos por segundo com baixa latência e estado durável";
    let quase = "o motor de streaming processa milhões de eventos por segundo com baixa latência e estado persistente";
    let outro =
        "a bolsa de valores fechou em alta puxada por papéis de energia e mineração nesta semana";
    let sig = hasher
        .text_signature(&tok, original, 2)
        .expect("shingle válido");
    lsh.insert(1, sig).expect("insere");
    for (nome, texto) in [("quase", quase), ("outro", outro)] {
        let s = hasher
            .text_signature(&tok, texto, 2)
            .expect("shingle válido");
        let ach = lsh.query(&s, 0.5).expect("consulta");
        let exato = jaccard_exact(
            &word_ngrams(&tok.tokenize(original), 2).expect("n válido"),
            &word_ngrams(&tok.tokenize(texto), 2).expect("n válido"),
        );
        match ach.first() {
            Some(m) => println!(
                "  {nome}: duplicata de {} jaccard~{:.2} (exato {:.2})",
                m.id, m.jaccard, exato
            ),
            None => println!("  {nome}: sem quase-duplicata (exato {exato:.2})"),
        }
    }

    // SimHash.
    println!("== SimHash ==");
    let sh = SimHasher::new(7);
    let mut idx = SimHashIndex::new(10, 100).expect("config válida");
    let fo = sh.fingerprint_text(&tok, original);
    idx.insert(1, fo).expect("insere");
    for (nome, texto) in [("quase", quase), ("outro", outro)] {
        let f = sh.fingerprint_text(&tok, texto);
        println!(
            "  {nome}: hamming={} vizinhos<=10: {}",
            fo.hamming(f),
            idx.query(f, 10).expect("consulta").len()
        );
    }
}

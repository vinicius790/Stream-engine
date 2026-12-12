//! Motor Analítico de Regressão e Classificação Online em Fluxo Contínuo.
//!
//! Este módulo fornece algoritmos industriais de aprendizado de máquina supervisionado em fluxo
//! (*stream learning*) com atualização incremental $O(d)$, rastreamento de deriva de conceito
//! (*concept drift*), otimizadores esparsos em larga escala e avaliação prequencial contínua.
//!
//! # Componentes Principais
//! - [`OnlineSgdModel`]: Gradiente Descendente Estocástico (SGD) com regularização L2 e suporte a ADWIN.
//! - [`FtrlProximalModel`]: Otimizador *Follow-The-Regularized-Leader* (Google FTRL-Proximal) com L1+L2 para esparsidade exata.
//! - [`PassiveAggressiveModel`]: Classificador e Regressor Passivo-Agressivo (PA, PA-I, PA-II) com atualização em passo fechado.
//! - [`OnlineStandardScaler`]: Normalizador de features em fluxo contínuo via algoritmo de Welford.
//! - [`AdwinDriftDetector`]: Detector de deriva adaptativo baseado em janelas de tamanho dinâmico (ADWIN).
//! - [`PageHinkleyDriftDetector`]: Detector de deriva cumulativo sequencial Page-Hinkley.
//! - [`PrequentialEvaluator`]: Avaliador prequencial de fluxo (MAE, RMSE, LogLoss, R²) com decaimento exponencial.

use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// Função sigmoide numericamente estável para evitar estouro em ponto flutuante.
#[inline]
pub fn sigmoid(z: f64) -> f64 {
    if z > 40.0 {
        1.0
    } else if z < -40.0 {
        0.0
    } else {
        1.0 / (1.0 + (-z).exp())
    }
}

// ============================================================================
// 1. ADWIN DRIFT DETECTOR
// ============================================================================

/// Detector de deriva conceitual adaptativo baseado em janela deslizante (ADWIN).
///
/// Monitora estatísticas de uma variável escalar contínua (ex: erro de previsão)
/// e ajusta dinamicamente a largura da janela, cortando subjanelas mais antigas
/// quando uma diferença estatisticamente significante de médias é detectada.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdwinDriftDetector {
    /// Janela de valores observados recentemente.
    pub window: VecDeque<f64>,
    /// Soma cumulativa de elementos na janela.
    pub total: f64,
    /// Variância estimada da janela atual.
    pub variance: f64,
    /// Largura atual da janela.
    pub width: usize,
    /// Nível de significância estatística $\delta \in (0, 1)$.
    pub delta: f64,
    /// Contador total de eventos de deriva detectados.
    pub drift_count: u64,
    /// Tamanho mínimo de subjanela para validação de divisão.
    pub min_subwindow_len: usize,
    /// Capacidade máxima suportada pela janela deslizante.
    pub max_window_len: usize,
}

impl AdwinDriftDetector {
    /// Cria uma nova instância de `AdwinDriftDetector` com nível de confiança $\delta$.
    pub fn new(delta: f64) -> Self {
        Self::with_limits(delta, 5, 2048)
    }

    /// Cria uma instância customizada com limites de tamanho mínimo e máximo de janela.
    pub fn with_limits(delta: f64, min_subwindow_len: usize, max_window_len: usize) -> Self {
        Self {
            window: VecDeque::with_capacity(max_window_len.min(512)),
            total: 0.0,
            variance: 0.0,
            width: 0,
            delta: delta.clamp(1e-6, 0.5),
            drift_count: 0,
            min_subwindow_len: min_subwindow_len.max(2),
            max_window_len: max_window_len.max(16),
        }
    }

    /// Adiciona um novo valor escalar ao fluxo e verifica a ocorrência de deriva.
    ///
    /// Retorna `true` se uma quebra estrutural na distribuição for detectada.
    pub fn add_element(&mut self, value: f64) -> bool {
        self.window.push_back(value);
        self.total += value;
        self.width += 1;

        // Atualização incremental de variância online (Welford simplificado)
        let mean = self.total / self.width as f64;
        let diff = value - mean;
        self.variance =
            ((self.variance * (self.width - 1) as f64) + diff * diff) / self.width as f64;

        if self.width > self.max_window_len {
            if let Some(removed) = self.window.pop_front() {
                self.total -= removed;
                self.width -= 1;
            }
        }

        self.check_drift()
    }

    /// Executa o teste de hipótese para todas as partições possíveis da janela.
    fn check_drift(&mut self) -> bool {
        if self.width < self.min_subwindow_len * 2 {
            return false;
        }

        let mut left_sum = 0.0;
        let mut left_len = 0;
        let mut drift_detected = false;
        let mut cut_point = 0;

        let total_n = self.width as f64;

        for &val in self.window.iter() {
            left_sum += val;
            left_len += 1;
            let right_len = self.width - left_len;

            if left_len < self.min_subwindow_len || right_len < self.min_subwindow_len {
                continue;
            }

            let right_sum = self.total - left_sum;
            let mean_left = left_sum / left_len as f64;
            let mean_right = right_sum / right_len as f64;

            let n0 = left_len as f64;
            let n1 = right_len as f64;
            let m = 1.0 / (1.0 / n0 + 1.0 / n1);
            let delta_prime = self.delta / total_n.ln().max(1.0);
            let eps_cut = ((1.0 / (2.0 * m)) * (4.0 / delta_prime).ln()).sqrt();

            if (mean_left - mean_right).abs() > eps_cut {
                drift_detected = true;
                cut_point = left_len;
                break;
            }
        }

        if drift_detected {
            self.drift_count += 1;
            // Descarta subjanela mais antiga pré-deriva
            for _ in 0..cut_point {
                if let Some(rem) = self.window.pop_front() {
                    self.total -= rem;
                    self.width -= 1;
                }
            }
        }

        drift_detected
    }

    /// Reseta todo o estado interno do detector de deriva.
    pub fn reset(&mut self) {
        self.window.clear();
        self.total = 0.0;
        self.variance = 0.0;
        self.width = 0;
    }

    /// Média atual da janela de observação.
    pub fn mean(&self) -> f64 {
        if self.width == 0 {
            0.0
        } else {
            self.total / self.width as f64
        }
    }

    /// Quantidade de elementos retidos na janela atual.
    pub fn len(&self) -> usize {
        self.width
    }

    /// Verifica se a janela está vazia.
    pub fn is_empty(&self) -> bool {
        self.width == 0
    }
}

// ============================================================================
// 2. ONLINE SGD MODEL
// ============================================================================

/// Modelo de Aprendizado Online via Gradiente Descendente Estocástico (SGD).
///
/// Suporta regressão linear e classificação logística binária com regularização L2,
/// decaimento de taxa de aprendizado e detector de deriva ADWIN integrado.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnlineSgdModel {
    /// Vetor de pesos lineares $w \in \mathbb{R}^d$.
    pub weights: Vec<f64>,
    /// Termo de viés (intercepto) $b \in \mathbb{R}$.
    pub bias: f64,
    /// Taxa de aprendizado inicial $\eta_0$.
    pub learning_rate: f64,
    /// Hiperparâmetro de regularização Ridge ($L_2$).
    pub l2_lambda: f64,
    /// Indicador se o modelo opera em modo de regressão logística (`true`) ou linear (`false`).
    pub logistic: bool,
    /// Total de instâncias observadas durante o ciclo de vida.
    pub samples_seen: u64,
    /// Detector adaptativo de deriva ADWIN opcional.
    pub drift_detector: Option<AdwinDriftDetector>,
}

impl OnlineSgdModel {
    /// Constrói um regressor linear online treinado via SGD.
    pub fn new_linear(num_features: usize, learning_rate: f64, l2_lambda: f64) -> Self {
        Self {
            weights: vec![0.0; num_features],
            bias: 0.0,
            learning_rate: learning_rate.max(1e-6),
            l2_lambda: l2_lambda.max(0.0),
            logistic: false,
            samples_seen: 0,
            drift_detector: None,
        }
    }

    /// Constrói um classificador logístico binário online treinado via SGD.
    pub fn new_logistic(num_features: usize, learning_rate: f64, l2_lambda: f64) -> Self {
        Self {
            weights: vec![0.0; num_features],
            bias: 0.0,
            learning_rate: learning_rate.max(1e-6),
            l2_lambda: l2_lambda.max(0.0),
            logistic: true,
            samples_seen: 0,
            drift_detector: None,
        }
    }

    /// Acopla um detector ADWIN para resetar ou adaptar pesos ao detectar deriva.
    pub fn with_drift_detector(mut self, delta: f64) -> Self {
        self.drift_detector = Some(AdwinDriftDetector::new(delta));
        self
    }

    /// Produz a predição para o vetor de atributos fornecido.
    ///
    /// Para regressão, retorna $\hat{y} = w^T x + b$.
    /// Para classificação, retorna a probabilidade calibrada $P(y=1|x) = \sigma(w^T x + b)$.
    pub fn predict(&self, features: &[f64]) -> f64 {
        let mut score = self.bias;
        for (w, &x) in self.weights.iter().zip(features.iter()) {
            score += *w * x;
        }

        if self.logistic {
            sigmoid(score)
        } else {
            score
        }
    }

    /// Ajusta incrementalmente os pesos do modelo com uma única amostra $(x_t, y_t)$.
    ///
    /// Retorna `true` se um evento de deriva de conceito causou redefinição de pesos.
    pub fn partial_fit(&mut self, features: &[f64], target: f64) -> bool {
        assert_eq!(
            features.len(),
            self.weights.len(),
            "Dimensão incompatível de features"
        );
        self.samples_seen += 1;

        let prediction = self.predict(features);
        let error = prediction - target;

        let mut drift_triggered = false;
        if let Some(ref mut detector) = self.drift_detector {
            let mean_before = detector.mean();
            if detector.add_element(error.abs()) {
                // Concept drift means the error got WORSE. A drop in the error level (the
                // model converging) is also a statistical change for ADWIN, but it must not
                // wipe out the weights that are producing it.
                if detector.mean() > mean_before {
                    drift_triggered = true;
                    // Ao detectar deriva severa, atenua pesos acumulados para adaptação rápida
                    for w in self.weights.iter_mut() {
                        *w *= 0.5;
                    }
                    self.bias *= 0.5;
                }
            }
        }

        // Taxa de aprendizado com decaimento inverso da raiz quadrada
        let eta = self.learning_rate / (1.0 + 0.0001 * (self.samples_seen as f64)).sqrt();

        for (w, &x) in self.weights.iter_mut().zip(features.iter()) {
            let grad = error * x + self.l2_lambda * *w;
            *w -= eta * grad;
        }

        self.bias -= eta * error;
        drift_triggered
    }

    /// Retorna uma referência imutável aos pesos atuais.
    pub fn weights(&self) -> &[f64] {
        &self.weights
    }

    /// Retorna o viés (*intercept*) atual.
    pub fn bias(&self) -> f64 {
        self.bias
    }
}

// ============================================================================
// 3. FTRL-PROXIMAL OPTIMIZER (Google Follow-The-Regularized-Leader)
// ============================================================================

/// Otimizador FTRL-Proximal industrial (McMahan et al., Google 2013).
///
/// Projetado para regressão linear e logística de larga escala em fluxos esparsos.
/// Combina regularizações $L_1$ e $L_2$ adaptando a taxa de aprendizado por coordenada
/// via acumulador de norma de gradiente $n_i$ e vetor de histórico proximal $z_i$,
/// induzindo coeficientes exatamente nulos ($w_i = 0$) para atributos irrelevantes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FtrlProximalModel {
    /// Taxa de aprendizado base $\alpha$.
    pub alpha: f64,
    /// Fator de amortecimento da taxa de aprendizado por coordenada $\beta$.
    pub beta: f64,
    /// Hiperparâmetro de regularização Lasso ($L_1$) para indução de esparsidade.
    pub l1_lambda: f64,
    /// Hiperparâmetro de regularização Ridge ($L_2$).
    pub l2_lambda: f64,
    /// Vetor de coordenadas proximais $z \in \mathbb{R}^d$.
    pub z: Vec<f64>,
    /// Acumulador de gradientes quadráticos por coordenada $n \in \mathbb{R}^d$.
    pub n: Vec<f64>,
    /// Vetor de pesos calculados sob demanda $w \in \mathbb{R}^d$.
    pub weights: Vec<f64>,
    /// Acumulador $z$ para o termo de viés.
    pub bias_z: f64,
    /// Acumulador $n$ para o termo de viés.
    pub bias_n: f64,
    /// Valor atual do viés.
    pub bias: f64,
    /// Modo de regressão logística (`true`) ou linear (`false`).
    pub logistic: bool,
    /// Contagem de instâncias processadas.
    pub samples_seen: u64,
}

impl FtrlProximalModel {
    /// Constrói um novo modelo FTRL-Proximal.
    pub fn new(
        num_features: usize,
        alpha: f64,
        beta: f64,
        l1_lambda: f64,
        l2_lambda: f64,
        logistic: bool,
    ) -> Self {
        Self {
            alpha: alpha.max(1e-6),
            beta: beta.max(0.0),
            l1_lambda: l1_lambda.max(0.0),
            l2_lambda: l2_lambda.max(0.0),
            z: vec![0.0; num_features],
            n: vec![0.0; num_features],
            weights: vec![0.0; num_features],
            bias_z: 0.0,
            bias_n: 0.0,
            bias: 0.0,
            logistic,
            samples_seen: 0,
        }
    }

    /// Calcula o peso atual da coordenada $i$ aplicando o limiar suave de corte $L_1$.
    #[inline]
    fn compute_weight(&self, z_i: f64, n_i: f64) -> f64 {
        if z_i.abs() <= self.l1_lambda {
            0.0
        } else {
            let sign = if z_i > 0.0 { 1.0 } else { -1.0 };
            let numerator = -(z_i - sign * self.l1_lambda);
            let denominator = (self.beta + n_i.sqrt()) / self.alpha + self.l2_lambda;
            numerator / denominator
        }
    }

    /// Reavalia e atualiza os pesos esparsos $w$ antes da inferência.
    pub fn refresh_weights(&mut self) {
        for i in 0..self.weights.len() {
            self.weights[i] = self.compute_weight(self.z[i], self.n[i]);
        }
        // Viés utiliza formulação proximal sem L1 (não induz viés zero desnecessariamente)
        let bias_denom = (self.beta + self.bias_n.sqrt()) / self.alpha + self.l2_lambda;
        self.bias = if bias_denom > 1e-12 {
            -self.bias_z / bias_denom
        } else {
            0.0
        };
    }

    /// Produz a predição para o vetor de atributos informado.
    pub fn predict(&self, features: &[f64]) -> f64 {
        let mut score = self.bias;
        for (w, &x) in self.weights.iter().zip(features.iter()) {
            if *w != 0.0 && x != 0.0 {
                score += *w * x;
            }
        }

        if self.logistic {
            sigmoid(score)
        } else {
            score
        }
    }

    /// Executa o passo de atualização proximal FTRL para a amostra $(x_t, y_t)$.
    #[allow(clippy::needless_range_loop)] // per-coordinate update indexes several parallel arrays
    pub fn partial_fit(&mut self, features: &[f64], target: f64) {
        assert_eq!(
            features.len(),
            self.weights.len(),
            "Tamanho de features inválido"
        );
        self.samples_seen += 1;

        // 1. Atualiza pesos com acumuladores correntes
        self.refresh_weights();

        // 2. Calcula predição e gradiente escalar da perda
        let pred = self.predict(features);
        let grad_loss = pred - target;

        // 3. Atualização por coordenada dos pesos
        for i in 0..features.len() {
            let x_i = features[i];
            let g_i = grad_loss * x_i;
            let g_sq = g_i * g_i;

            let n_old = self.n[i];
            let n_new = n_old + g_sq;
            self.n[i] = n_new;

            let sigma = (n_new.sqrt() - n_old.sqrt()) / self.alpha;
            self.z[i] += g_i - sigma * self.weights[i];
        }

        // 4. Atualização do viés
        let g_bias = grad_loss;
        let g_bias_sq = g_bias * g_bias;
        let n_bias_old = self.bias_n;
        let n_bias_new = n_bias_old + g_bias_sq;
        self.bias_n = n_bias_new;

        let sigma_bias = (n_bias_new.sqrt() - n_bias_old.sqrt()) / self.alpha;
        self.bias_z += g_bias - sigma_bias * self.bias;

        // 5. Atualiza vetor público de pesos finais
        self.refresh_weights();
    }

    /// Retorna a proporção de pesos exatamente iguais a zero (métrica de esparsidade).
    pub fn sparsity(&self) -> f64 {
        if self.weights.is_empty() {
            return 1.0;
        }
        let zeros = self.weights.iter().filter(|&&w| w == 0.0).count();
        zeros as f64 / self.weights.len() as f64
    }
}

// ============================================================================
// 4. PASSIVE-AGGRESSIVE ONLINE LEARNING (PA, PA-I, PA-II)
// ============================================================================

/// Variantes algorítmicas do framework Passivo-Agressivo (Crammer et al., 2006).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PassiveAggressiveVariant {
    /// PA clássico: atualização exata sem tolerância a ruído ($C = \infty$).
    PA,
    /// PA-I: regularização branda com limitação superior via constante $C$.
    PA1,
    /// PA-II: regularização quadrática em espaço de folga com suavização $1 / (2C)$.
    PA2,
}

/// Modelo de aprendizado online Passivo-Agressivo.
///
/// Oferece garantia analítica de passo ótimo fechado $\tau_t$ para classificação
/// com perda hinge e regressão com perda $\epsilon$-insensível.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PassiveAggressiveModel {
    /// Vetor de pesos.
    pub weights: Vec<f64>,
    /// Termo de viés.
    pub bias: f64,
    /// Parâmetro de agressividade / regularização $C > 0$.
    pub c: f64,
    /// Margem de tolerância $\epsilon \ge 0$ para regressão.
    pub epsilon: f64,
    /// Variante do algoritmo (PA, PA-I ou PA-II).
    pub variant: PassiveAggressiveVariant,
    /// Define se opera como classificador (`true`) ou regressor (`false`).
    pub is_classifier: bool,
    /// Total de instâncias observadas.
    pub samples_seen: u64,
}

impl PassiveAggressiveModel {
    /// Constrói um regressor passivo-agressivo.
    pub fn new_regressor(
        num_features: usize,
        c: f64,
        epsilon: f64,
        variant: PassiveAggressiveVariant,
    ) -> Self {
        Self {
            weights: vec![0.0; num_features],
            bias: 0.0,
            c: c.max(1e-5),
            epsilon: epsilon.max(0.0),
            variant,
            is_classifier: false,
            samples_seen: 0,
        }
    }

    /// Constrói um classificador passivo-agressivo com margem rígida ou relaxada.
    pub fn new_classifier(num_features: usize, c: f64, variant: PassiveAggressiveVariant) -> Self {
        Self {
            weights: vec![0.0; num_features],
            bias: 0.0,
            c: c.max(1e-5),
            epsilon: 0.0,
            variant,
            is_classifier: true,
            samples_seen: 0,
        }
    }

    /// Predição bruta $w^T x + b$.
    pub fn predict(&self, features: &[f64]) -> f64 {
        let mut sum = self.bias;
        for (w, &x) in self.weights.iter().zip(features.iter()) {
            sum += *w * x;
        }
        sum
    }

    /// Realiza um passo de aprendizado fechado a partir da perda pontual.
    ///
    /// Retorna a taxa analítica de aprendizado $\tau_t$ calculada.
    pub fn partial_fit(&mut self, features: &[f64], target: f64) -> f64 {
        assert_eq!(features.len(), self.weights.len(), "Dimensão inconsistente");
        self.samples_seen += 1;

        let pred = self.predict(features);

        // Norma euclidiana quadrada $\|x\|^2 + 1$ (incluindo dimensão de viés)
        let mut norm_sq = 1.0;
        for &x in features {
            norm_sq += x * x;
        }

        let (loss, sign) = if self.is_classifier {
            // Rótulo alvo esperado em {-1.0, 1.0}
            let y = if target > 0.0 { 1.0 } else { -1.0 };
            let hinge_loss = (1.0 - y * pred).max(0.0);
            (hinge_loss, y)
        } else {
            // Regressão epsilon-insensível
            let diff = target - pred;
            let eps_loss = (diff.abs() - self.epsilon).max(0.0);
            let s = if diff >= 0.0 { 1.0 } else { -1.0 };
            (eps_loss, s)
        };

        if loss <= 0.0 || norm_sq < 1e-12 {
            return 0.0;
        }

        // Determina o tamanho analítico do passo ótimo tau
        let tau = match self.variant {
            PassiveAggressiveVariant::PA => loss / norm_sq,
            PassiveAggressiveVariant::PA1 => (loss / norm_sq).min(self.c),
            PassiveAggressiveVariant::PA2 => loss / (norm_sq + 1.0 / (2.0 * self.c)),
        };

        // Aplicação do gradiente analítico com projeção imediata
        let step = tau * sign;
        for (w, &x) in self.weights.iter_mut().zip(features.iter()) {
            *w += step * x;
        }
        self.bias += step;

        tau
    }
}

// ============================================================================
// 5. ONLINE STANDARD SCALER (Welford Stream Normalizer)
// ============================================================================

/// Padronizador Online de Features baseado no algoritmo de variância de Welford.
///
/// Mantém média amostral e variância estável com complexidade de memória $O(d)$
/// sem a necessidade de reprocessar históricos prévios.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnlineStandardScaler {
    /// Quantidade de instâncias processadas.
    pub count: u64,
    /// Médias correntes por feature.
    pub mean: Vec<f64>,
    /// Acumulador $M_{2, i} = \sum (x_i - \bar{x})^2$ para cada feature.
    pub m2: Vec<f64>,
    /// Épsilon para evitar divisão por zero em atributos constantes.
    pub epsilon: f64,
}

impl OnlineStandardScaler {
    /// Constrói um padronizador online para $d$ dimensões.
    pub fn new(num_features: usize) -> Self {
        Self {
            count: 0,
            mean: vec![0.0; num_features],
            m2: vec![0.0; num_features],
            epsilon: 1e-8,
        }
    }

    /// Atualiza as estatísticas correntes com um novo vetor de features.
    pub fn partial_fit(&mut self, features: &[f64]) {
        assert_eq!(
            features.len(),
            self.mean.len(),
            "Dimensão incompatível com scaler"
        );
        self.count += 1;
        let n = self.count as f64;

        for (i, &x) in features.iter().enumerate() {
            let delta = x - self.mean[i];
            self.mean[i] += delta / n;
            let delta2 = x - self.mean[i];
            self.m2[i] += delta * delta2;
        }
    }

    /// Retorna a variância amostral atual por dimensão.
    pub fn variance(&self) -> Vec<f64> {
        if self.count < 2 {
            vec![1.0; self.mean.len()]
        } else {
            self.m2
                .iter()
                .map(|&m| (m / (self.count - 1) as f64).max(0.0))
                .collect()
        }
    }

    /// Retorna o desvio padrão corrente por feature.
    pub fn std_dev(&self) -> Vec<f64> {
        self.variance()
            .into_iter()
            .map(|v| (v + self.epsilon).sqrt())
            .collect()
    }

    /// Normaliza um vetor de features aplicando $z = \frac{x - \mu}{\sigma}$.
    pub fn transform(&self, features: &[f64]) -> Vec<f64> {
        let stds = self.std_dev();
        features
            .iter()
            .enumerate()
            .map(|(i, &x)| (x - self.mean[i]) / stds[i])
            .collect()
    }

    /// Atualiza estatísticas e retorna o vetor transformado em uma única passagem.
    pub fn fit_transform(&mut self, features: &[f64]) -> Vec<f64> {
        self.partial_fit(features);
        self.transform(features)
    }

    /// Desfaz a normalização retornando à escala original $x = z \cdot \sigma + \mu$.
    pub fn inverse_transform(&self, scaled: &[f64]) -> Vec<f64> {
        let stds = self.std_dev();
        scaled
            .iter()
            .enumerate()
            .map(|(i, &z)| z * stds[i] + self.mean[i])
            .collect()
    }
}

// ============================================================================
// 6. PAGE-HINKLEY DRIFT DETECTOR
// ============================================================================

/// Detector de deriva sequencial cumulativo Page-Hinkley.
///
/// Monitora variações pontuais na média de uma distribuição de resíduos.
/// Extremamente leve para execução inline em pipelines analíticos de alta vazão.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageHinkleyDriftDetector {
    /// Limiar crítico $h$ que desencadeia alarme de deriva.
    pub threshold: f64,
    /// Fator de tolerância $\delta$ para pequenas oscilações aceitáveis.
    pub delta: f64,
    /// Quantidade mínima de instâncias antes de armar o alarme.
    pub min_instances: u64,
    /// Total de instâncias processadas.
    pub sample_count: u64,
    /// Média global acumulada.
    pub mean: f64,
    /// Soma cumulativa dos resíduos $U_t$.
    pub cumulative_sum: f64,
    /// Mínimo histórico da soma cumulativa $m_t$.
    pub min_cumulative_sum: f64,
    /// Total de alarmes de deriva disparados.
    pub drift_count: u64,
}

impl PageHinkleyDriftDetector {
    /// Cria um novo detector Page-Hinkley.
    pub fn new(threshold: f64, delta: f64) -> Self {
        Self {
            threshold: threshold.max(1e-4),
            delta: delta.max(0.0),
            min_instances: 30,
            sample_count: 0,
            mean: 0.0,
            cumulative_sum: 0.0,
            min_cumulative_sum: 0.0,
            drift_count: 0,
        }
    }

    /// Adiciona uma amostra escalar ao detector. Retorna `true` se houver deriva.
    pub fn add_element(&mut self, value: f64) -> bool {
        self.sample_count += 1;
        self.mean += (value - self.mean) / self.sample_count as f64;

        self.cumulative_sum += value - self.mean - self.delta;
        if self.cumulative_sum < self.min_cumulative_sum {
            self.min_cumulative_sum = self.cumulative_sum;
        }

        let ph_statistic = self.cumulative_sum - self.min_cumulative_sum;

        if self.sample_count > self.min_instances && ph_statistic > self.threshold {
            self.drift_count += 1;
            self.reset();
            true
        } else {
            false
        }
    }

    /// Reseta acumuladores para nova fase de vigilância.
    pub fn reset(&mut self) {
        self.cumulative_sum = 0.0;
        self.min_cumulative_sum = 0.0;
        self.sample_count = 0;
        self.mean = 0.0;
    }
}

// ============================================================================
// 7. PREQUENTIAL EVALUATOR
// ============================================================================

/// Avaliador Prequencial de Fluxo Contínuo (*Test-then-Train*).
///
/// Computa métricas acumuladas com fator de amortecimento exponencial $\gamma \in (0, 1]$,
/// priorizando erros recentes sobre o passado distante sem custo de alocação de buffers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrequentialEvaluator {
    /// Fator de atenuação geométrica $\gamma \le 1.0$.
    pub decay_factor: f64,
    /// Total absoluto de amostras registradas.
    pub samples: u64,
    /// Soma ponderada das amostras.
    pub weight_sum: f64,
    /// Acumulador ponderado de erro absoluto (MAE).
    pub abs_error_sum: f64,
    /// Acumulador ponderado de erro quadrático (RMSE).
    pub sq_error_sum: f64,
    /// Acumulador ponderado de perda logarítmica binária (LogLoss).
    pub log_loss_sum: f64,
    /// Soma ponderada dos valores alvos observados (para $R^2$).
    pub target_sum: f64,
    /// Soma quadrática ponderada dos valores alvos.
    pub target_sq_sum: f64,
}

impl PrequentialEvaluator {
    /// Constrói um novo avaliador prequencial com decaimento exponencial.
    pub fn new(decay_factor: f64) -> Self {
        Self {
            decay_factor: decay_factor.clamp(0.1, 1.0),
            samples: 0,
            weight_sum: 0.0,
            abs_error_sum: 0.0,
            sq_error_sum: 0.0,
            log_loss_sum: 0.0,
            target_sum: 0.0,
            target_sq_sum: 0.0,
        }
    }

    /// Atualiza métricas prequenciais a partir de uma predição antes do aprendizado.
    pub fn update(&mut self, prediction: f64, target: f64) {
        self.samples += 1;

        // Aplica decaimento aos valores históricos
        self.weight_sum = self.weight_sum * self.decay_factor + 1.0;
        let err = prediction - target;
        let abs_err = err.abs();
        let sq_err = err * err;

        self.abs_error_sum = self.abs_error_sum * self.decay_factor + abs_err;
        self.sq_error_sum = self.sq_error_sum * self.decay_factor + sq_err;

        // Perda logarítmica com saturação de segurança
        let p_clamped = prediction.clamp(1e-12, 1.0 - 1e-12);
        let log_loss = if target > 0.5 {
            -p_clamped.ln()
        } else {
            -(1.0 - p_clamped).ln()
        };
        self.log_loss_sum = self.log_loss_sum * self.decay_factor + log_loss;

        self.target_sum = self.target_sum * self.decay_factor + target;
        self.target_sq_sum = self.target_sq_sum * self.decay_factor + (target * target);
    }

    /// Erro Médio Absoluto (MAE) ponderado.
    pub fn mae(&self) -> f64 {
        if self.weight_sum < 1e-12 {
            0.0
        } else {
            self.abs_error_sum / self.weight_sum
        }
    }

    /// Raiz do Erro Quadrático Médio (RMSE) ponderado.
    pub fn rmse(&self) -> f64 {
        if self.weight_sum < 1e-12 {
            0.0
        } else {
            (self.sq_error_sum / self.weight_sum).sqrt()
        }
    }

    /// Média ponderada da perda logarítmica (LogLoss).
    pub fn log_loss(&self) -> f64 {
        if self.weight_sum < 1e-12 {
            0.0
        } else {
            self.log_loss_sum / self.weight_sum
        }
    }

    /// Coeficiente de determinação streaming $R^2$.
    pub fn r2_score(&self) -> f64 {
        if self.weight_sum < 1e-12 {
            return 0.0;
        }
        let mean_y = self.target_sum / self.weight_sum;
        let total_variance = (self.target_sq_sum / self.weight_sum) - (mean_y * mean_y);
        let mse = self.sq_error_sum / self.weight_sum;

        if total_variance < 1e-9 {
            0.0
        } else {
            1.0 - (mse / total_variance)
        }
    }
}

// ============================================================================
// 8. TESTES UNITÁRIOS RIGOROSOS (14 TESTES)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_adwin_no_drift_stationary() {
        let mut detector = AdwinDriftDetector::new(0.05);
        let mut drifts = 0;
        for i in 0..100 {
            let val = 10.0 + ((i % 5) as f64) * 0.1;
            if detector.add_element(val) {
                drifts += 1;
            }
        }
        assert_eq!(drifts, 0, "Série estacionária não deve disparar deriva");
        assert!(detector.mean() > 9.9 && detector.mean() < 10.5);
    }

    #[test]
    fn test_adwin_detects_sudden_mean_shift() {
        let mut detector = AdwinDriftDetector::with_limits(0.01, 5, 200);
        for _ in 0..60 {
            detector.add_element(1.0);
        }
        let mut detected = false;
        for _ in 0..60 {
            if detector.add_element(100.0) {
                detected = true;
                break;
            }
        }
        assert!(
            detected,
            "Salto abrupto de média de 1.0 para 100.0 deve ser detectado pelo ADWIN"
        );
        assert!(detector.drift_count >= 1);
    }

    #[test]
    fn test_online_sgd_linear_convergence() {
        // Alvo: y = 2.0 * x0 - 3.0 * x1 + 0.5
        let mut model = OnlineSgdModel::new_linear(2, 0.05, 0.0001);
        for i in 0..1500 {
            let x0 = ((i % 10) as f64) / 5.0;
            let x1 = (((i + 2) % 7) as f64) / 3.0;
            let target = 2.0 * x0 - 3.0 * x1 + 0.5;
            model.partial_fit(&[x0, x1], target);
        }

        let test_x = [1.5, 0.5];
        let expected = 2.0 * 1.5 - 3.0 * 0.5 + 0.5; // 2.0
        let pred = model.predict(&test_x);
        assert!(
            (pred - expected).abs() < 0.25,
            "SGD linear deve convergir para os coeficientes corretos"
        );
    }

    #[test]
    fn test_online_sgd_logistic_binary_classification() {
        // Classe 1 se x0 + x1 > 1.0, caso contrário 0
        let mut model = OnlineSgdModel::new_logistic(2, 0.1, 0.001);
        for i in 0..1200 {
            let x0 = (i % 20) as f64 / 10.0;
            let x1 = ((i * 3) % 20) as f64 / 10.0;
            let label = if x0 + x1 > 1.0 { 1.0 } else { 0.0 };
            model.partial_fit(&[x0, x1], label);
        }

        let p_high = model.predict(&[1.5, 1.5]);
        let p_low = model.predict(&[0.1, 0.1]);
        assert!(
            p_high > 0.7,
            "Probabilidade estimada deve ser alta para classe 1"
        );
        assert!(
            p_low < 0.3,
            "Probabilidade estimada deve ser baixa para classe 0"
        );
    }

    #[test]
    fn test_online_sgd_with_adwin_drift_reset() {
        let mut model = OnlineSgdModel::new_linear(1, 0.05, 0.0).with_drift_detector(0.01);
        for _ in 0..100 {
            model.partial_fit(&[1.0], 5.0);
        }
        let mut drift_seen = false;
        for _ in 0..100 {
            if model.partial_fit(&[1.0], 500.0) {
                drift_seen = true;
                break;
            }
        }
        assert!(
            drift_seen,
            "ADWIN acoplado ao SGD deve sinalizar deriva ao alterar o alvo de 5 para 500"
        );
    }

    #[test]
    fn test_ftrl_proximal_linear_regression() {
        let mut ftrl = FtrlProximalModel::new(2, 0.1, 1.0, 0.0, 0.001, false);
        for i in 0..2000 {
            let x0 = (i % 5) as f64;
            let x1 = ((i + 1) % 3) as f64;
            let y = 1.5 * x0 + 0.8 * x1 - 1.0;
            ftrl.partial_fit(&[x0, x1], y);
        }

        let pred = ftrl.predict(&[2.0, 1.0]);
        let target = 1.5 * 2.0 + 0.8 * 1.0 - 1.0; // 2.8
        assert!(
            (pred - target).abs() < 0.35,
            "FTRL deve estimar regressão linear satisfatoriamente"
        );
    }

    #[test]
    fn test_ftrl_proximal_l1_exact_sparsity() {
        // Modelo com 4 features onde x1 e x2 são ruídos puros
        let mut ftrl = FtrlProximalModel::new(4, 0.1, 1.0, 5.0, 0.01, false);
        for i in 0..1000 {
            let x0 = (i % 7) as f64 / 3.0;
            let x1 = ((i * 11) % 5) as f64 * 0.01; // ruído irrelevante
            let x2 = ((i * 13) % 5) as f64 * 0.01; // ruído irrelevante
            let x3 = (i % 9) as f64 / 4.0;
            let y = 4.0 * x0 - 2.5 * x3;
            ftrl.partial_fit(&[x0, x1, x2, x3], y);
        }

        // L1 forte deve zerar exatamente os pesos de x1 e x2
        assert_eq!(
            ftrl.weights[1], 0.0,
            "Feature ruído 1 deve ter peso zerado exatamente por L1"
        );
        assert_eq!(
            ftrl.weights[2], 0.0,
            "Feature ruído 2 deve ter peso zerado exatamente por L1"
        );
        assert!(
            ftrl.sparsity() >= 0.5,
            "Esparsidade calculada deve ser de no mínimo 50%"
        );
    }

    #[test]
    fn test_ftrl_proximal_logistic_classification() {
        let mut ftrl = FtrlProximalModel::new(2, 0.2, 1.0, 0.01, 0.01, true);
        for i in 0..1500 {
            let x0 = (i % 10) as f64 / 5.0;
            let x1 = ((i + 3) % 10) as f64 / 5.0;
            let y = if x0 * 2.0 - x1 > 0.5 { 1.0 } else { 0.0 };
            ftrl.partial_fit(&[x0, x1], y);
        }

        assert!(ftrl.predict(&[3.0, 0.5]) > 0.65);
        assert!(ftrl.predict(&[0.1, 2.5]) < 0.35);
    }

    #[test]
    fn test_passive_aggressive_regression_pa1() {
        let mut pa =
            PassiveAggressiveModel::new_regressor(2, 0.8, 0.05, PassiveAggressiveVariant::PA1);
        for i in 0..1000 {
            let x0 = (i % 6) as f64 * 0.5;
            let x1 = (i % 4) as f64 * 0.3;
            let y = 3.0 * x0 + 1.2 * x1 + 0.5;
            pa.partial_fit(&[x0, x1], y);
        }

        let p = pa.predict(&[2.0, 1.0]);
        let expected = 3.0 * 2.0 + 1.2 * 1.0 + 0.5; // 7.7
        assert!(
            (p - expected).abs() < 0.45,
            "PA-1 Regressor deve aproximar a reta analítica"
        );
    }

    #[test]
    fn test_passive_aggressive_classification_pa2() {
        let mut pa = PassiveAggressiveModel::new_classifier(2, 1.0, PassiveAggressiveVariant::PA2);
        for i in 0..800 {
            let x0 = (i % 10) as f64 - 5.0;
            let x1 = ((i * 2) % 10) as f64 - 5.0;
            let target = if x0 + x1 > 0.0 { 1.0 } else { -1.0 };
            pa.partial_fit(&[x0, x1], target);
        }

        assert!(
            pa.predict(&[4.0, 3.0]) > 0.0,
            "PA-2 deve prever positivo para pontos no quadrante superior"
        );
        assert!(
            pa.predict(&[-4.0, -3.0]) < 0.0,
            "PA-2 deve prever negativo para pontos no quadrante inferior"
        );
    }

    #[test]
    fn test_online_standard_scaler_welford_accuracy() {
        let mut scaler = OnlineStandardScaler::new(2);
        let data = [
            [2.0, 10.0],
            [4.0, 20.0],
            [4.0, 30.0],
            [4.0, 40.0],
            [6.0, 50.0],
        ];

        for row in &data {
            scaler.partial_fit(row);
        }

        // Média de [2, 4, 4, 4, 6] = 4.0; Média de [10, 20, 30, 40, 50] = 30.0
        assert!((scaler.mean[0] - 4.0).abs() < 1e-6);
        assert!((scaler.mean[1] - 30.0).abs() < 1e-6);

        let vars = scaler.variance();
        // Variância amostral (N-1=4):
        // col 0: ((2-4)^2 + 3*(4-4)^2 + (6-4)^2) / 4 = (4 + 0 + 4) / 4 = 2.0
        assert!((vars[0] - 2.0).abs() < 1e-6);
        // col 1: (400 + 100 + 0 + 100 + 400) / 4 = 1000 / 4 = 250.0
        assert!((vars[1] - 250.0).abs() < 1e-6);
    }

    #[test]
    fn test_online_standard_scaler_transform_inverse() {
        let mut scaler = OnlineStandardScaler::new(1);
        for v in 1..=100 {
            scaler.partial_fit(&[v as f64]);
        }

        let raw = [75.0];
        let normalized = scaler.transform(&raw);
        let restored = scaler.inverse_transform(&normalized);

        assert!(
            (restored[0] - raw[0]).abs() < 1e-5,
            "A transformação inversa deve restaurar os valores originais"
        );
    }

    #[test]
    fn test_page_hinkley_drift_detector() {
        let mut ph = PageHinkleyDriftDetector::new(15.0, 0.1);
        for _ in 0..50 {
            assert!(
                !ph.add_element(5.0),
                "Sinal estável não dispara Page-Hinkley"
            );
        }

        let mut drift_detected = false;
        for _ in 0..50 {
            if ph.add_element(50.0) {
                drift_detected = true;
                break;
            }
        }
        assert!(
            drift_detected,
            "Elevação drástica no resíduo deve ativar alarme Page-Hinkley"
        );
        assert_eq!(ph.drift_count, 1);
    }

    #[test]
    fn test_prequential_evaluator_metrics() {
        let mut eval = PrequentialEvaluator::new(1.0);
        eval.update(10.0, 8.0); // err = 2.0, sq = 4.0
        eval.update(5.0, 6.0); // err = 1.0, sq = 1.0
        eval.update(12.0, 12.0); // err = 0.0, sq = 0.0

        assert!((eval.mae() - (3.0 / 3.0)).abs() < 1e-6, "MAE deve ser 1.0");
        assert!(
            (eval.rmse() - (5.0 / 3.0_f64).sqrt()).abs() < 1e-6,
            "RMSE deve ser sqrt(5/3)"
        );
        assert!(eval.samples == 3);
    }
}

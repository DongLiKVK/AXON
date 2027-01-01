//! Extensible workload taxonomy (5 categories, 30 workload kinds) and default profiles.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Top-level workload category grouping for scheduling policy and accounting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadCategory {
    AiInference,
    ModelTraining,
    SmsMemory,
    Engineering,
    Background,
}

impl WorkloadCategory {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AiInference => "ai_inference",
            Self::ModelTraining => "model_training",
            Self::SmsMemory => "sms_memory",
            Self::Engineering => "engineering",
            Self::Background => "background",
        }
    }
}

impl fmt::Display for WorkloadCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Default scheduling and hardware hint profile for a [`WorkloadKind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadProfile {
    pub default_min_vram_mib: u64,
    pub estimated_runtime_secs: u64,
    pub preemptible_default: bool,
    pub checkpoint_supported_default: bool,
    pub exclusive_gpu_default: bool,
    pub supports_cpu_fallback: bool,
}

/// All 30 canonical AECP V1.0 workload kinds across 5 categories (task spec section 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadKind {
    // AI 推理 (6)
    LlmInference,
    CodeGeneration,
    CodeReview,
    ToolCalling,
    ModelRouting,
    MultiAgentExecution,
    // 模型训练 (7)
    SftTraining,
    QloraTraining,
    LoraTraining,
    Distillation,
    ModelPruning,
    Quantization,
    ModelEvaluation,
    // SMS 记忆计算 (6)
    Embedding,
    Reranking,
    DocumentProcessing,
    KnowledgeIndexing,
    MemoryConsolidation,
    SemanticDeduplication,
    // 工程计算 (6)
    Compilation,
    UnitTest,
    IntegrationTest,
    StaticAnalysis,
    DataProcessing,
    GpuKernelBenchmark,
    // 后台计算 (5)
    DatasetPreparation,
    HistoricalIndexing,
    CacheWarmup,
    OfflineAnalysis,
    ResearchExperiment,
}

impl WorkloadKind {
    /// Complete ordered list of all 30 workload kinds.
    pub const ALL: [Self; 30] = [
        // AI inference
        Self::LlmInference,
        Self::CodeGeneration,
        Self::CodeReview,
        Self::ToolCalling,
        Self::ModelRouting,
        Self::MultiAgentExecution,
        // Model training
        Self::SftTraining,
        Self::QloraTraining,
        Self::LoraTraining,
        Self::Distillation,
        Self::ModelPruning,
        Self::Quantization,
        Self::ModelEvaluation,
        // SMS memory compute
        Self::Embedding,
        Self::Reranking,
        Self::DocumentProcessing,
        Self::KnowledgeIndexing,
        Self::MemoryConsolidation,
        Self::SemanticDeduplication,
        // Engineering compute
        Self::Compilation,
        Self::UnitTest,
        Self::IntegrationTest,
        Self::StaticAnalysis,
        Self::DataProcessing,
        Self::GpuKernelBenchmark,
        // Background compute
        Self::DatasetPreparation,
        Self::HistoricalIndexing,
        Self::CacheWarmup,
        Self::OfflineAnalysis,
        Self::ResearchExperiment,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LlmInference => "llm_inference",
            Self::CodeGeneration => "code_generation",
            Self::CodeReview => "code_review",
            Self::ToolCalling => "tool_calling",
            Self::ModelRouting => "model_routing",
            Self::MultiAgentExecution => "multi_agent_execution",
            Self::SftTraining => "sft_training",
            Self::QloraTraining => "qlora_training",
            Self::LoraTraining => "lora_training",
            Self::Distillation => "distillation",
            Self::ModelPruning => "model_pruning",
            Self::Quantization => "quantization",
            Self::ModelEvaluation => "model_evaluation",
            Self::Embedding => "embedding",
            Self::Reranking => "reranking",
            Self::DocumentProcessing => "document_processing",
            Self::KnowledgeIndexing => "knowledge_indexing",
            Self::MemoryConsolidation => "memory_consolidation",
            Self::SemanticDeduplication => "semantic_deduplication",
            Self::Compilation => "compilation",
            Self::UnitTest => "unit_test",
            Self::IntegrationTest => "integration_test",
            Self::StaticAnalysis => "static_analysis",
            Self::DataProcessing => "data_processing",
            Self::GpuKernelBenchmark => "gpu_kernel_benchmark",
            Self::DatasetPreparation => "dataset_preparation",
            Self::HistoricalIndexing => "historical_indexing",
            Self::CacheWarmup => "cache_warmup",
            Self::OfflineAnalysis => "offline_analysis",
            Self::ResearchExperiment => "research_experiment",
        }
    }

    #[must_use]
    pub const fn category(self) -> WorkloadCategory {
        match self {
            Self::LlmInference
            | Self::CodeGeneration
            | Self::CodeReview
            | Self::ToolCalling
            | Self::ModelRouting
            | Self::MultiAgentExecution => WorkloadCategory::AiInference,
            Self::SftTraining
            | Self::QloraTraining
            | Self::LoraTraining
            | Self::Distillation
            | Self::ModelPruning
            | Self::Quantization
            | Self::ModelEvaluation => WorkloadCategory::ModelTraining,
            Self::Embedding
            | Self::Reranking
            | Self::DocumentProcessing
            | Self::KnowledgeIndexing
            | Self::MemoryConsolidation
            | Self::SemanticDeduplication => WorkloadCategory::SmsMemory,
            Self::Compilation
            | Self::UnitTest
            | Self::IntegrationTest
            | Self::StaticAnalysis
            | Self::DataProcessing
            | Self::GpuKernelBenchmark => WorkloadCategory::Engineering,
            Self::DatasetPreparation
            | Self::HistoricalIndexing
            | Self::CacheWarmup
            | Self::OfflineAnalysis
            | Self::ResearchExperiment => WorkloadCategory::Background,
        }
    }

    #[must_use]
    pub const fn is_inference(self) -> bool {
        matches!(self.category(), WorkloadCategory::AiInference)
    }

    #[must_use]
    pub const fn is_training(self) -> bool {
        matches!(self.category(), WorkloadCategory::ModelTraining)
    }

    #[must_use]
    pub const fn is_sms(self) -> bool {
        matches!(self.category(), WorkloadCategory::SmsMemory)
    }

    #[must_use]
    pub const fn is_engineering(self) -> bool {
        matches!(self.category(), WorkloadCategory::Engineering)
    }

    #[must_use]
    pub const fn is_background(self) -> bool {
        matches!(self.category(), WorkloadCategory::Background)
    }

    /// Returns the deterministic default resource and preemption profile for this workload.
    #[must_use]
    pub const fn default_profile(self) -> WorkloadProfile {
        match self {
            Self::LlmInference => profile(4096, 30, false, false, false, false),
            Self::CodeGeneration => profile(4096, 45, false, false, false, false),
            Self::CodeReview => profile(4096, 60, false, false, false, false),
            Self::ToolCalling => profile(3072, 20, false, false, false, false),
            Self::ModelRouting => profile(1024, 5, false, false, false, true),
            Self::MultiAgentExecution => profile(6144, 180, false, true, false, false),
            Self::SftTraining => profile(7168, 3600, true, true, true, false),
            Self::QloraTraining => profile(6144, 2400, true, true, true, false),
            Self::LoraTraining => profile(6656, 1800, true, true, true, false),
            Self::Distillation => profile(7168, 2700, true, true, true, false),
            Self::ModelPruning => profile(5120, 900, true, true, true, false),
            Self::Quantization => profile(4096, 600, true, true, true, true),
            Self::ModelEvaluation => profile(4096, 600, true, true, false, false),
            Self::Embedding => profile(1024, 30, true, false, false, true),
            Self::Reranking => profile(1024, 20, true, false, false, true),
            Self::DocumentProcessing => profile(0, 60, true, true, false, true),
            Self::KnowledgeIndexing => profile(1024, 300, true, true, false, true),
            Self::MemoryConsolidation => profile(1536, 300, true, true, false, true),
            Self::SemanticDeduplication => profile(512, 180, true, true, false, true),
            Self::Compilation => profile(0, 120, false, false, false, true),
            Self::UnitTest => profile(0, 120, false, false, false, true),
            Self::IntegrationTest => profile(0, 300, false, false, false, true),
            Self::StaticAnalysis => profile(0, 90, true, false, false, true),
            Self::DataProcessing => profile(0, 300, true, true, false, true),
            Self::GpuKernelBenchmark => profile(2048, 120, false, false, true, false),
            Self::DatasetPreparation => profile(512, 900, true, true, false, true),
            Self::HistoricalIndexing => profile(1024, 1200, true, true, false, true),
            Self::CacheWarmup => profile(2048, 60, true, false, false, false),
            Self::OfflineAnalysis => profile(1024, 600, true, true, false, true),
            Self::ResearchExperiment => profile(4096, 1800, true, true, true, false),
        }
    }
}

impl fmt::Display for WorkloadKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

const fn profile(
    default_min_vram_mib: u64,
    estimated_runtime_secs: u64,
    preemptible_default: bool,
    checkpoint_supported_default: bool,
    exclusive_gpu_default: bool,
    supports_cpu_fallback: bool,
) -> WorkloadProfile {
    WorkloadProfile {
        default_min_vram_mib,
        estimated_runtime_secs,
        preemptible_default,
        checkpoint_supported_default,
        exclusive_gpu_default,
        supports_cpu_fallback,
    }
}

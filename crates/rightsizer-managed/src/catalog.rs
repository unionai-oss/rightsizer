//! Machine-type catalogs and shared helpers for managed ML services
//! (SPEC §5.8, managed-ml.md).

use std::collections::BTreeMap;

use rightsizer_core::{AcceleratorId, Bytes, GpuShape, MilliCpu, Shape};
use rightsizer_plugin::{Native, PluginError};
use serde_json::Value;

const GIB: u64 = 1 << 30;

/// Reserved OS + platform-agent memory fraction (5%, SPEC §5.8 / aws.md §3.2).
pub fn default_reserved(mem_bytes: u64) -> Bytes {
    Bytes((mem_bytes as f64 * 0.05).round() as u64)
}

#[allow(clippy::too_many_arguments)]
fn shape(name: &str, vcpu: u32, mem_gib: f64, gpu: Option<(AcceleratorId, u32)>, family: &str, standard: f64, spot: f64) -> Shape {
    let mem = (mem_gib * GIB as f64).round() as u64;
    let mut price = BTreeMap::new();
    price.insert("default".into(), standard);
    price.insert("standard".into(), standard);
    price.insert("spot".into(), spot);
    Shape {
        name: name.into(),
        cpu: MilliCpu(vcpu * 1000),
        memory: Bytes(mem),
        reserved: default_reserved(mem),
        gpu: gpu.map(|(accel, count)| GpuShape { accel, count }),
        price,
        family: family.into(),
    }
}

/// Built-in Google Vertex AI machine catalog (us-central1 training rates,
/// including Vertex AI training premium over Compute Engine; managed-ml.md §1).
pub fn vertex_catalog() -> Vec<Shape> {
    use AcceleratorId::*;
    let mut s = vec![
        // e2-standard
        shape("e2-standard-2", 2, 8.0, None, "e2-standard", 0.084, 0.025),
        shape("e2-standard-4", 4, 16.0, None, "e2-standard", 0.168, 0.050),
        shape("e2-standard-8", 8, 32.0, None, "e2-standard", 0.335, 0.101),
        shape("e2-standard-16", 16, 64.0, None, "e2-standard", 0.671, 0.201),
        shape("e2-standard-32", 32, 128.0, None, "e2-standard", 1.341, 0.402),
        // e2-highmem
        shape("e2-highmem-2", 2, 16.0, None, "e2-highmem", 0.113, 0.034),
        shape("e2-highmem-4", 4, 32.0, None, "e2-highmem", 0.226, 0.068),
        shape("e2-highmem-8", 8, 64.0, None, "e2-highmem", 0.452, 0.136),
        shape("e2-highmem-16", 16, 128.0, None, "e2-highmem", 0.904, 0.271),
        // n1-standard
        shape("n1-standard-4", 4, 15.0, None, "n1-standard", 0.228, 0.068),
        shape("n1-standard-8", 8, 30.0, None, "n1-standard", 0.456, 0.137),
        shape("n1-standard-16", 16, 60.0, None, "n1-standard", 0.912, 0.274),
        shape("n1-standard-32", 32, 120.0, None, "n1-standard", 1.824, 0.547),
        shape("n1-standard-64", 64, 240.0, None, "n1-standard", 3.648, 1.094),
        shape("n1-standard-96", 96, 360.0, None, "n1-standard", 5.472, 1.642),
        // n1-highmem
        shape("n1-highmem-4", 4, 26.0, None, "n1-highmem", 0.284, 0.085),
        shape("n1-highmem-8", 8, 52.0, None, "n1-highmem", 0.568, 0.170),
        shape("n1-highmem-16", 16, 104.0, None, "n1-highmem", 1.136, 0.341),
        shape("n1-highmem-32", 32, 208.0, None, "n1-highmem", 2.272, 0.682),
        shape("n1-highmem-64", 64, 416.0, None, "n1-highmem", 4.544, 1.363),
        shape("n1-highmem-96", 96, 624.0, None, "n1-highmem", 6.816, 2.045),
        // n2-standard
        shape("n2-standard-4", 4, 16.0, None, "n2-standard", 0.233, 0.070),
        shape("n2-standard-8", 8, 32.0, None, "n2-standard", 0.466, 0.140),
        shape("n2-standard-16", 16, 64.0, None, "n2-standard", 0.932, 0.280),
        shape("n2-standard-32", 32, 128.0, None, "n2-standard", 1.864, 0.559),
        shape("n2-standard-64", 64, 256.0, None, "n2-standard", 3.728, 1.118),
        shape("n2-standard-96", 96, 384.0, None, "n2-standard", 5.592, 1.678),
        // n2-highmem
        shape("n2-highmem-4", 4, 32.0, None, "n2-highmem", 0.314, 0.094),
        shape("n2-highmem-8", 8, 64.0, None, "n2-highmem", 0.628, 0.188),
        shape("n2-highmem-16", 16, 128.0, None, "n2-highmem", 1.256, 0.377),
        shape("n2-highmem-32", 32, 256.0, None, "n2-highmem", 2.512, 0.754),
        shape("n2-highmem-64", 64, 512.0, None, "n2-highmem", 5.024, 1.507),
        // c2-standard
        shape("c2-standard-4", 4, 16.0, None, "c2-standard", 0.251, 0.075),
        shape("c2-standard-8", 8, 32.0, None, "c2-standard", 0.502, 0.151),
        shape("c2-standard-16", 16, 64.0, None, "c2-standard", 1.004, 0.301),
        shape("c2-standard-32", 32, 128.0, None, "c2-standard", 2.008, 0.602),
        // g2-standard (L4-24G)
        shape("g2-standard-4", 4, 16.0, Some((L4_24G, 1)), "g2-standard", 0.850, 0.298),
        shape("g2-standard-8", 8, 32.0, Some((L4_24G, 1)), "g2-standard", 1.045, 0.366),
        shape("g2-standard-12", 12, 48.0, Some((L4_24G, 1)), "g2-standard", 1.240, 0.434),
        shape("g2-standard-16", 16, 64.0, Some((L4_24G, 1)), "g2-standard", 1.435, 0.502),
        shape("g2-standard-24", 24, 96.0, Some((L4_24G, 2)), "g2-standard", 2.480, 0.868),
        shape("g2-standard-32", 32, 128.0, Some((L4_24G, 1)), "g2-standard", 2.215, 0.775),
        shape("g2-standard-48", 48, 192.0, Some((L4_24G, 4)), "g2-standard", 4.960, 1.736),
        shape("g2-standard-96", 96, 384.0, Some((L4_24G, 8)), "g2-standard", 9.920, 3.472),
        // a2-highgpu (A100-40G)
        shape("a2-highgpu-1g", 12, 85.0, Some((A100_40G, 1)), "a2-highgpu", 4.020, 1.407),
        shape("a2-highgpu-2g", 24, 170.0, Some((A100_40G, 2)), "a2-highgpu", 8.040, 2.814),
        shape("a2-highgpu-4g", 48, 340.0, Some((A100_40G, 4)), "a2-highgpu", 16.080, 5.628),
        shape("a2-highgpu-8g", 96, 680.0, Some((A100_40G, 8)), "a2-highgpu", 32.160, 11.256),
        // a2-ultragpu (A100-80G)
        shape("a2-ultragpu-1g", 12, 170.0, Some((A100_80G, 1)), "a2-ultragpu", 5.560, 1.946),
        shape("a2-ultragpu-2g", 24, 340.0, Some((A100_80G, 2)), "a2-ultragpu", 11.120, 3.892),
        shape("a2-ultragpu-4g", 48, 680.0, Some((A100_80G, 4)), "a2-ultragpu", 22.240, 7.784),
        shape("a2-ultragpu-8g", 96, 1360.0, Some((A100_80G, 8)), "a2-ultragpu", 44.480, 15.568),
        // a3-highgpu / a3-megagpu / a3-ultragpu
        shape("a3-highgpu-1g", 26, 234.0, Some((H100_80G, 1)), "a3-highgpu", 12.100, 4.235),
        shape("a3-highgpu-2g", 52, 468.0, Some((H100_80G, 2)), "a3-highgpu", 24.200, 8.470),
        shape("a3-highgpu-4g", 104, 936.0, Some((H100_80G, 4)), "a3-highgpu", 48.400, 16.940),
        shape("a3-highgpu-8g", 208, 1872.0, Some((H100_80G, 8)), "a3-highgpu", 96.800, 33.880),
        shape("a3-megagpu-8g", 208, 1872.0, Some((H100_80G, 8)), "a3-megagpu", 108.000, 37.800),
        shape("a3-ultragpu-8g", 224, 2952.0, Some((H200_141G, 8)), "a3-ultragpu", 132.000, 46.200),
    ];
    for sh in &mut s {
        if let Some(&std_p) = sh.price.get("standard") {
            sh.price.insert("flex_start".into(), (std_p * 0.55 * 1000.0).round() / 1000.0);
        }
    }
    s
}

/// Built-in Azure Machine Learning VM catalog (East US VM meter rates; managed-ml.md §3).
pub fn azureml_catalog() -> Vec<Shape> {
    use AcceleratorId::*;
    vec![
        // DS_v2
        shape("Standard_DS3_v2", 4, 14.0, None, "DS_v2", 0.293, 0.059),
        shape("Standard_DS4_v2", 8, 28.0, None, "DS_v2", 0.585, 0.117),
        shape("Standard_DS5_v2", 16, 56.0, None, "DS_v2", 1.170, 0.234),
        // D_v4
        shape("Standard_D2s_v4", 2, 8.0, None, "D_v4", 0.096, 0.024),
        shape("Standard_D4s_v4", 4, 16.0, None, "D_v4", 0.192, 0.048),
        shape("Standard_D8s_v4", 8, 32.0, None, "D_v4", 0.384, 0.096),
        shape("Standard_D16s_v4", 16, 64.0, None, "D_v4", 0.768, 0.192),
        shape("Standard_D32s_v4", 32, 128.0, None, "D_v4", 1.536, 0.384),
        shape("Standard_D64s_v4", 64, 256.0, None, "D_v4", 3.072, 0.768),
        // D_v5
        shape("Standard_D2s_v5", 2, 8.0, None, "D_v5", 0.096, 0.024),
        shape("Standard_D4s_v5", 4, 16.0, None, "D_v5", 0.192, 0.048),
        shape("Standard_D8s_v5", 8, 32.0, None, "D_v5", 0.384, 0.096),
        shape("Standard_D16s_v5", 16, 64.0, None, "D_v5", 0.768, 0.192),
        shape("Standard_D32s_v5", 32, 128.0, None, "D_v5", 1.536, 0.384),
        shape("Standard_D64s_v5", 64, 256.0, None, "D_v5", 3.072, 0.768),
        // E_v4 (memory optimized)
        shape("Standard_E4s_v4", 4, 32.0, None, "E_v4", 0.252, 0.063),
        shape("Standard_E8s_v4", 8, 64.0, None, "E_v4", 0.504, 0.126),
        shape("Standard_E16s_v4", 16, 128.0, None, "E_v4", 1.008, 0.252),
        shape("Standard_E32s_v4", 32, 256.0, None, "E_v4", 2.016, 0.504),
        shape("Standard_E64s_v4", 64, 512.0, None, "E_v4", 4.032, 1.008),
        // E_v5
        shape("Standard_E4s_v5", 4, 32.0, None, "E_v5", 0.252, 0.063),
        shape("Standard_E8s_v5", 8, 64.0, None, "E_v5", 0.504, 0.126),
        shape("Standard_E16s_v5", 16, 128.0, None, "E_v5", 1.008, 0.252),
        shape("Standard_E32s_v5", 32, 256.0, None, "E_v5", 2.016, 0.504),
        shape("Standard_E64s_v5", 64, 512.0, None, "E_v5", 4.032, 1.008),
        // F_v2 (compute optimized)
        shape("Standard_F4s_v2", 4, 8.0, None, "F_v2", 0.169, 0.042),
        shape("Standard_F8s_v2", 8, 16.0, None, "F_v2", 0.338, 0.085),
        shape("Standard_F16s_v2", 16, 32.0, None, "F_v2", 0.677, 0.169),
        shape("Standard_F32s_v2", 32, 64.0, None, "F_v2", 1.353, 0.338),
        // NCasT4_v3 (T4-16G)
        shape("Standard_NC4as_T4_v3", 4, 28.0, Some((T4_16G, 1)), "NCasT4_v3", 0.526, 0.158),
        shape("Standard_NC8as_T4_v3", 8, 56.0, Some((T4_16G, 1)), "NCasT4_v3", 0.752, 0.226),
        shape("Standard_NC16as_T4_v3", 16, 110.0, Some((T4_16G, 1)), "NCasT4_v3", 1.204, 0.361),
        shape("Standard_NC64as_T4_v3", 64, 440.0, Some((T4_16G, 4)), "NCasT4_v3", 4.352, 1.306),
        // NVadsA10_v5 (A10-24G)
        shape("Standard_NV36ads_A10_v5", 36, 440.0, Some((A10_24G, 1)), "NVadsA10_v5", 3.600, 1.080),
        shape("Standard_NV72ads_A10_v5", 72, 880.0, Some((A10_24G, 2)), "NVadsA10_v5", 7.200, 2.160),
        // NC_A100_v4 (A100-80G)
        shape("Standard_NC24ads_A100_v4", 24, 220.0, Some((A100_80G, 1)), "NC_A100_v4", 3.673, 1.102),
        shape("Standard_NC48ads_A100_v4", 48, 440.0, Some((A100_80G, 2)), "NC_A100_v4", 7.346, 2.204),
        shape("Standard_NC96ads_A100_v4", 96, 880.0, Some((A100_80G, 4)), "NC_A100_v4", 14.692, 4.408),
        // ND_A100_v4
        shape("Standard_ND96asr_v4", 96, 900.0, Some((A100_40G, 8)), "ND_A100_v4", 27.200, 8.160),
        shape("Standard_ND96amsr_A100_v4", 96, 1900.0, Some((A100_80G, 8)), "NDm_A100_v4", 32.770, 9.831),
        // NC_H100_v5 / ND_H100_v5 / ND_H200_v5
        shape("Standard_NC40ads_H100_v5", 40, 320.0, Some((H100_80G, 1)), "NC_H100_v5", 6.980, 2.443),
        shape("Standard_NC80adis_H100_v5", 80, 640.0, Some((H100_80G, 2)), "NC_H100_v5", 13.960, 4.886),
        shape("Standard_ND96isr_H100_v5", 96, 1900.0, Some((H100_80G, 8)), "ND_H100_v5", 98.320, 34.412),
        shape("Standard_ND96isr_H200_v5", 96, 1900.0, Some((H200_141G, 8)), "ND_H200_v5", 118.000, 41.300),
    ]
}

/// Built-in Databricks node-type catalog (VM prices only — DBU rates per node
/// type are not in system tables; managed-ml.md §4). `cloud` selects `"aws"`,
/// `"azure"`, `"gcp"`, or all three when `None`.
pub fn databricks_catalog(cloud: Option<&str>) -> Vec<Shape> {
    use AcceleratorId::*;
    let aws = || -> Vec<Shape> {
        vec![
            // m5 / m6i
            shape("m5.large", 2, 8.0, None, "m5", 0.096, 0.038),
            shape("m5.xlarge", 4, 16.0, None, "m5", 0.192, 0.077),
            shape("m5.2xlarge", 8, 32.0, None, "m5", 0.384, 0.154),
            shape("m5.4xlarge", 16, 64.0, None, "m5", 0.768, 0.307),
            shape("m5.8xlarge", 32, 128.0, None, "m5", 1.536, 0.614),
            shape("m5.12xlarge", 48, 192.0, None, "m5", 2.304, 0.922),
            shape("m5.16xlarge", 64, 256.0, None, "m5", 3.072, 1.229),
            shape("m5d.xlarge", 4, 16.0, None, "m5d", 0.226, 0.090),
            shape("m5d.2xlarge", 8, 32.0, None, "m5d", 0.452, 0.181),
            shape("m5d.4xlarge", 16, 64.0, None, "m5d", 0.904, 0.362),
            shape("m6i.xlarge", 4, 16.0, None, "m6i", 0.192, 0.077),
            shape("m6i.2xlarge", 8, 32.0, None, "m6i", 0.384, 0.154),
            shape("m6i.4xlarge", 16, 64.0, None, "m6i", 0.768, 0.307),
            shape("m6i.8xlarge", 32, 128.0, None, "m6i", 1.536, 0.614),
            // r5 / r6i
            shape("r5.xlarge", 4, 32.0, None, "r5", 0.252, 0.101),
            shape("r5.2xlarge", 8, 64.0, None, "r5", 0.504, 0.202),
            shape("r5.4xlarge", 16, 128.0, None, "r5", 1.008, 0.403),
            shape("r5.8xlarge", 32, 256.0, None, "r5", 2.016, 0.806),
            shape("r6i.xlarge", 4, 32.0, None, "r6i", 0.252, 0.101),
            shape("r6i.2xlarge", 8, 64.0, None, "r6i", 0.504, 0.202),
            shape("r6i.4xlarge", 16, 128.0, None, "r6i", 1.008, 0.403),
            shape("r6i.8xlarge", 32, 256.0, None, "r6i", 2.016, 0.806),
            // c5 / c6i
            shape("c5.xlarge", 4, 8.0, None, "c5", 0.170, 0.068),
            shape("c5.2xlarge", 8, 16.0, None, "c5", 0.340, 0.136),
            shape("c5.4xlarge", 16, 32.0, None, "c5", 0.680, 0.272),
            shape("c6i.xlarge", 4, 8.0, None, "c6i", 0.170, 0.068),
            shape("c6i.2xlarge", 8, 16.0, None, "c6i", 0.340, 0.136),
            shape("c6i.4xlarge", 16, 32.0, None, "c6i", 0.680, 0.272),
            // i3
            shape("i3.xlarge", 4, 30.5, None, "i3", 0.312, 0.125),
            shape("i3.2xlarge", 8, 61.0, None, "i3", 0.624, 0.250),
            shape("i3.4xlarge", 16, 122.0, None, "i3", 1.248, 0.499),
            // g4dn (T4-16G)
            shape("g4dn.xlarge", 4, 16.0, Some((T4_16G, 1)), "g4dn", 0.526, 0.210),
            shape("g4dn.2xlarge", 8, 32.0, Some((T4_16G, 1)), "g4dn", 0.752, 0.301),
            shape("g4dn.4xlarge", 16, 64.0, Some((T4_16G, 1)), "g4dn", 1.204, 0.482),
            shape("g4dn.8xlarge", 32, 128.0, Some((T4_16G, 1)), "g4dn", 2.176, 0.870),
            shape("g4dn.12xlarge", 48, 192.0, Some((T4_16G, 4)), "g4dn", 3.912, 1.565),
            // g5 (A10G-24G)
            shape("g5.xlarge", 4, 16.0, Some((A10G_24G, 1)), "g5", 1.006, 0.402),
            shape("g5.2xlarge", 8, 32.0, Some((A10G_24G, 1)), "g5", 1.212, 0.485),
            shape("g5.4xlarge", 16, 64.0, Some((A10G_24G, 1)), "g5", 1.624, 0.650),
            shape("g5.8xlarge", 32, 128.0, Some((A10G_24G, 1)), "g5", 2.448, 0.979),
            shape("g5.12xlarge", 48, 192.0, Some((A10G_24G, 4)), "g5", 5.672, 2.269),
            shape("g5.24xlarge", 96, 384.0, Some((A10G_24G, 4)), "g5", 8.144, 3.258),
            shape("g5.48xlarge", 192, 768.0, Some((A10G_24G, 8)), "g5", 16.288, 6.515),
            // p4d / p5
            shape("p4d.24xlarge", 96, 1152.0, Some((A100_40G, 8)), "p4d", 32.773, 13.109),
            shape("p4de.24xlarge", 96, 1152.0, Some((A100_80G, 8)), "p4de", 40.966, 16.386),
            shape("p5.48xlarge", 192, 2048.0, Some((H100_80G, 8)), "p5", 98.320, 39.328),
        ]
    };
    let serverless_gpu = || -> Vec<Shape> {
        vec![
            shape("GPU_1xA10G", 8, 32.0, Some((A10G_24G, 1)), "serverless-gpu", 1.800, 1.800),
            shape("GPU_4xA10G", 32, 128.0, Some((A10G_24G, 4)), "serverless-gpu", 7.200, 7.200),
            shape("GPU_1xH100", 24, 240.0, Some((H100_80G, 1)), "serverless-gpu", 12.000, 12.000),
            shape("GPU_8xH100", 192, 1920.0, Some((H100_80G, 8)), "serverless-gpu", 96.000, 96.000),
        ]
    };
    match cloud.map(str::to_ascii_lowercase).as_deref() {
        Some("aws") => {
            let mut v = aws();
            v.extend(serverless_gpu());
            v
        }
        Some("azure") => {
            let mut v = azureml_catalog();
            v.extend(serverless_gpu());
            v
        }
        Some("gcp") => {
            let mut v = vertex_catalog();
            v.extend(serverless_gpu());
            v
        }
        _ => {
            let mut v = aws();
            v.extend(azureml_catalog());
            v.extend(vertex_catalog());
            v.extend(serverless_gpu());
            v
        }
    }
}

/// Built-in AWS SageMaker AI `ml.*` instance catalog (us-west-2 rates; aws.md §3.2).
///
/// Each shape carries `"training"`, `"processing"`, `"transform"`, `"spot"`, and
/// `"default"` hourly prices, plus 5% reserved OS/agent memory.
pub fn sagemaker_catalog() -> Vec<Shape> {
    use AcceleratorId::*;
    let sm = |name: &str, vcpu: u32, mem_gib: f64, gpu: Option<(AcceleratorId, u32)>, family: &str, train: f64, spot: f64| -> Shape {
        let mem = (mem_gib * GIB as f64).round() as u64;
        let mut price = BTreeMap::new();
        price.insert("default".into(), train);
        price.insert("training".into(), train);
        price.insert("processing".into(), train);
        price.insert("transform".into(), train);
        price.insert("spot".into(), spot);
        Shape {
            name: name.into(),
            cpu: MilliCpu(vcpu * 1000),
            memory: Bytes(mem),
            reserved: default_reserved(mem),
            gpu: gpu.map(|(accel, count)| GpuShape { accel, count }),
            price,
            family: family.into(),
        }
    };
    vec![
        // ml.m5 (general purpose)
        sm("ml.m5.large", 2, 8.0, None, "ml.m5", 0.115, 0.035),
        sm("ml.m5.xlarge", 4, 16.0, None, "ml.m5", 0.230, 0.069),
        sm("ml.m5.2xlarge", 8, 32.0, None, "ml.m5", 0.461, 0.138),
        sm("ml.m5.4xlarge", 16, 64.0, None, "ml.m5", 0.922, 0.277),
        sm("ml.m5.12xlarge", 48, 192.0, None, "ml.m5", 2.765, 0.830),
        sm("ml.m5.24xlarge", 96, 384.0, None, "ml.m5", 5.530, 1.659),
        // ml.c5 (compute optimized)
        sm("ml.c5.xlarge", 4, 8.0, None, "ml.c5", 0.204, 0.061),
        sm("ml.c5.2xlarge", 8, 16.0, None, "ml.c5", 0.408, 0.122),
        sm("ml.c5.4xlarge", 16, 32.0, None, "ml.c5", 0.816, 0.245),
        sm("ml.c5.9xlarge", 36, 72.0, None, "ml.c5", 1.836, 0.551),
        sm("ml.c5.18xlarge", 72, 144.0, None, "ml.c5", 3.672, 1.102),
        // ml.r5 (memory optimized)
        sm("ml.r5.large", 2, 16.0, None, "ml.r5", 0.151, 0.045),
        sm("ml.r5.xlarge", 4, 32.0, None, "ml.r5", 0.302, 0.091),
        sm("ml.r5.2xlarge", 8, 64.0, None, "ml.r5", 0.605, 0.182),
        sm("ml.r5.4xlarge", 16, 128.0, None, "ml.r5", 1.210, 0.363),
        sm("ml.r5.12xlarge", 48, 384.0, None, "ml.r5", 3.629, 1.089),
        sm("ml.r5.24xlarge", 96, 768.0, None, "ml.r5", 7.258, 2.177),
        // ml.g4dn (T4-16G)
        sm("ml.g4dn.xlarge", 4, 16.0, Some((T4_16G, 1)), "ml.g4dn", 0.736, 0.221),
        sm("ml.g4dn.2xlarge", 8, 32.0, Some((T4_16G, 1)), "ml.g4dn", 0.940, 0.282),
        sm("ml.g4dn.4xlarge", 16, 64.0, Some((T4_16G, 1)), "ml.g4dn", 1.505, 0.452),
        sm("ml.g4dn.8xlarge", 32, 128.0, Some((T4_16G, 1)), "ml.g4dn", 2.720, 0.816),
        sm("ml.g4dn.12xlarge", 48, 192.0, Some((T4_16G, 4)), "ml.g4dn", 4.890, 1.467),
        sm("ml.g4dn.16xlarge", 64, 256.0, Some((T4_16G, 1)), "ml.g4dn", 5.440, 1.632),
        // ml.g5 (A10G-24G: xlarge/2xl/4xl/8xl/16xl = 1 GPU; 12xl/24xl = 4; 48xl = 8)
        sm("ml.g5.xlarge", 4, 16.0, Some((A10G_24G, 1)), "ml.g5", 1.408, 0.422),
        sm("ml.g5.2xlarge", 8, 32.0, Some((A10G_24G, 1)), "ml.g5", 1.515, 0.455),
        sm("ml.g5.4xlarge", 16, 64.0, Some((A10G_24G, 1)), "ml.g5", 2.030, 0.609),
        sm("ml.g5.8xlarge", 32, 128.0, Some((A10G_24G, 1)), "ml.g5", 3.060, 0.918),
        sm("ml.g5.12xlarge", 48, 192.0, Some((A10G_24G, 4)), "ml.g5", 7.090, 2.127),
        sm("ml.g5.16xlarge", 64, 256.0, Some((A10G_24G, 1)), "ml.g5", 5.120, 1.536),
        sm("ml.g5.24xlarge", 96, 384.0, Some((A10G_24G, 4)), "ml.g5", 10.180, 3.054),
        sm("ml.g5.48xlarge", 192, 768.0, Some((A10G_24G, 8)), "ml.g5", 20.360, 6.108),
        // ml.g6 (L4-24G)
        sm("ml.g6.xlarge", 4, 16.0, Some((L4_24G, 1)), "ml.g6", 1.127, 0.338),
        sm("ml.g6.2xlarge", 8, 32.0, Some((L4_24G, 1)), "ml.g6", 1.370, 0.411),
        sm("ml.g6.4xlarge", 16, 64.0, Some((L4_24G, 1)), "ml.g6", 1.856, 0.557),
        sm("ml.g6.8xlarge", 32, 128.0, Some((L4_24G, 1)), "ml.g6", 2.828, 0.848),
        sm("ml.g6.12xlarge", 48, 192.0, Some((L4_24G, 4)), "ml.g6", 6.443, 1.933),
        sm("ml.g6.24xlarge", 96, 384.0, Some((L4_24G, 4)), "ml.g6", 9.358, 2.807),
        sm("ml.g6.48xlarge", 192, 768.0, Some((L4_24G, 8)), "ml.g6", 18.716, 5.615),
        // ml.p4d / ml.p4de / ml.p5
        sm("ml.p4d.24xlarge", 96, 1152.0, Some((A100_40G, 8)), "ml.p4d", 37.688, 11.306),
        sm("ml.p4de.24xlarge", 96, 1152.0, Some((A100_80G, 8)), "ml.p4de", 47.110, 14.133),
        sm("ml.p5.48xlarge", 192, 2048.0, Some((H100_80G, 8)), "ml.p5", 113.060, 33.918),
    ]
}

/// Built-in AWS Batch EC2 instance catalog with registered memory (aws.md §4.2).
///
/// Batch advertises slightly less memory than installed RAM (e.g., ~97% minus 32 MiB
/// ECS agent overhead), represented in `reserved`.
pub fn aws_batch_ec2_catalog() -> Vec<Shape> {
    use AcceleratorId::*;
    let ec2 =
        |name: &str, vcpu: u32, installed_mib: u64, registered_mib: u64, gpu: Option<(AcceleratorId, u32)>, family: &str, on_demand: f64, spot: f64| -> Shape {
            let mib = 1u64 << 20;
            let mem = installed_mib * mib;
            let reserved = installed_mib.saturating_sub(registered_mib) * mib + 32 * mib;
            let mut price = BTreeMap::new();
            price.insert("default".into(), on_demand);
            price.insert("standard".into(), on_demand);
            price.insert("spot".into(), spot);
            Shape {
                name: name.into(),
                cpu: MilliCpu(vcpu * 1000),
                memory: Bytes(mem),
                reserved: Bytes(reserved.min(mem)),
                gpu: gpu.map(|(accel, count)| GpuShape { accel, count }),
                price,
                family: family.into(),
            }
        };
    vec![
        ec2("m5.large", 2, 8192, 7985, None, "m5", 0.096, 0.032),
        ec2("m5.xlarge", 4, 16384, 15970, None, "m5", 0.192, 0.064),
        ec2("m5.2xlarge", 8, 32768, 31940, None, "m5", 0.384, 0.128),
        ec2("m5.4xlarge", 16, 65536, 63880, None, "m5", 0.768, 0.256),
        ec2("m5.8xlarge", 32, 131072, 127760, None, "m5", 1.536, 0.512),
        ec2("m5.16xlarge", 64, 262144, 255520, None, "m5", 3.072, 1.024),
        ec2("c5.xlarge", 4, 8192, 7985, None, "c5", 0.170, 0.057),
        ec2("c5.2xlarge", 8, 16384, 15970, None, "c5", 0.340, 0.113),
        ec2("c5.4xlarge", 16, 32768, 31940, None, "c5", 0.680, 0.227),
        ec2("c5.9xlarge", 36, 73728, 71865, None, "c5", 1.530, 0.510),
        ec2("r5.large", 2, 16384, 15970, None, "r5", 0.126, 0.042),
        ec2("r5.xlarge", 4, 32768, 31940, None, "r5", 0.252, 0.084),
        ec2("r5.2xlarge", 8, 65536, 63880, None, "r5", 0.504, 0.168),
        ec2("r5.4xlarge", 16, 131072, 127760, None, "r5", 1.008, 0.336),
        ec2("g4dn.xlarge", 4, 16384, 15970, Some((T4_16G, 1)), "g4dn", 0.526, 0.158),
        ec2("g4dn.2xlarge", 8, 32768, 31940, Some((T4_16G, 1)), "g4dn", 0.752, 0.226),
        ec2("g5.xlarge", 4, 16384, 15970, Some((A10G_24G, 1)), "g5", 1.006, 0.302),
        ec2("g5.2xlarge", 8, 32768, 31940, Some((A10G_24G, 1)), "g5", 1.212, 0.364),
        ec2("g5.4xlarge", 16, 65536, 63880, Some((A10G_24G, 1)), "g5", 1.624, 0.487),
        ec2("g5.12xlarge", 48, 196608, 191640, Some((A10G_24G, 4)), "g5", 5.672, 1.702),
        ec2("p4d.24xlarge", 96, 1179648, 1150000, Some((A100_40G, 8)), "p4d", 32.773, 9.832),
    ]
}

/// Legal AWS Batch Fargate vCPU / memory combinations (aws.md §4.2).
pub fn aws_fargate_combos() -> Vec<rightsizer_core::Combo> {
    use rightsizer_core::Combo;
    let mib = |m: u64| Bytes(m * (1u64 << 20));
    let gib = |g: u64| Bytes(g * GIB);
    let range_gib = |lo: u64, hi: u64, step: u64| -> Vec<Bytes> { (lo..=hi).step_by(step as usize).map(gib).collect() };
    vec![
        Combo { cpu: MilliCpu(250), memory: vec![mib(512), gib(1), gib(2)] },
        Combo { cpu: MilliCpu(500), memory: vec![gib(1), gib(2), gib(3), gib(4)] },
        Combo { cpu: MilliCpu(1000), memory: range_gib(2, 8, 1) },
        Combo { cpu: MilliCpu(2000), memory: range_gib(4, 16, 1) },
        Combo { cpu: MilliCpu(4000), memory: range_gib(8, 30, 1) },
        Combo { cpu: MilliCpu(8000), memory: range_gib(16, 60, 4) },
        Combo { cpu: MilliCpu(16000), memory: range_gib(32, 120, 8) },
        // AWS Batch on Fargate 32 vCPU supports only 60 GiB, 120 GiB, and 244 GiB.
        Combo { cpu: MilliCpu(32000), memory: vec![mib(61440), mib(122880), mib(249856)] },
    ]
}

/// Built-in multi-cloud catalog used by launchers (SkyPilot, dstack) when no
/// live cloud catalog is provided (launchers.md §1.2, §2.2).
pub fn launcher_catalog() -> Vec<Shape> {
    let mut out = aws_batch_ec2_catalog();
    out.extend(vertex_catalog());
    out
}

/// Merge custom/override shapes (by name) on top of a base catalog.
pub fn merge_catalog(mut base: Vec<Shape>, extra: Vec<Shape>) -> Vec<Shape> {
    if extra.is_empty() {
        return base;
    }
    for sh in extra {
        if let Some(pos) = base.iter().position(|x| x.name == sh.name) {
            base[pos] = sh;
        } else {
            base.push(sh);
        }
    }
    base
}

/// Filter a catalog according to family and explicit allow-list rules (SPEC §5.8,
/// aws.md §3.2): keep shapes in the prior's family (unless `families` is
/// non-empty, in which case keep shapes in `families` ∪ {prior.family}), and
/// intersect with `allowed` when given. Always preserves the prior shape itself
/// if it is in the catalog.
pub fn filter_catalog(catalog: &[Shape], prior_name: Option<&str>, families: &[String], allowed: Option<&[String]>) -> Vec<Shape> {
    let prior = prior_name.and_then(|n| catalog.iter().find(|s| s.name == n));
    let prior_family = prior.map(|s| s.family.as_str());
    catalog
        .iter()
        .filter(|s| {
            if Some(s.name.as_str()) == prior_name {
                return true;
            }
            if let Some(allow) = allowed
                && !allow.is_empty()
                && !allow.iter().any(|a| a == &s.name)
            {
                return false;
            }
            if !families.is_empty() {
                if !families.iter().any(|f| f == &s.family) && Some(s.family.as_str()) != prior_family {
                    return false;
                }
            } else if let Some(pf) = prior_family
                && s.family != pf
            {
                return false;
            }
            true
        })
        .cloned()
        .collect()
}

/// Find a catalog shape by exact name.
pub fn find_shape<'a>(catalog: &'a [Shape], name: &str) -> Option<&'a Shape> {
    catalog.iter().find(|s| s.name == name)
}

/// Sanitize a string into a valid `Tenant` segment (`[A-Za-z0-9._@+=,-]`, not `.`/`..`).
pub fn sanitize_segment(raw: &str, fallback: &str) -> String {
    let s: String = raw.trim().chars().map(|c| if c.is_ascii_alphanumeric() || "._@+=,-".contains(c) { c } else { '-' }).take(120).collect();
    if s.is_empty() || s == "." || s == ".." { fallback.to_string() } else { s }
}

/// Sanitize a string into a valid workload key suffix (≤ 500 UTF-8 bytes, no empty/`.`/`..` segments).
pub fn sanitize_suffix(raw: &str, fallback: &str) -> String {
    let parts: Vec<String> = raw
        .split('/')
        .map(|seg| {
            let clean: String = seg.chars().filter(|c| !c.is_control() && !c.is_whitespace()).collect();
            if clean.is_empty() || clean == "." || clean == ".." { String::new() } else { clean }
        })
        .filter(|s| !s.is_empty())
        .collect();
    if parts.is_empty() {
        return fallback.to_string();
    }
    let joined = parts.join("/");
    let truncated = if joined.len() <= 500 {
        joined
    } else {
        let mut end = 500;
        while end > 0 && !joined.is_char_boundary(end) {
            end -= 1;
        }
        joined[..end].to_string()
    };
    let mut final_parts: Vec<&str> = truncated.split('/').filter(|s| !s.is_empty() && *s != "." && *s != "..").collect();
    if final_parts.is_empty() {
        fallback.to_string()
    } else {
        final_parts.shrink_to_fit();
        final_parts.join("/")
    }
}

/// Parse a `Native` submission into a JSON `Value` (accepts YAML or JSON documents,
/// `Native::Object`, or `Native::ApiCall`).
pub fn parse_native_value(native: &Native) -> Result<Value, PluginError> {
    match native {
        Native::Document { bytes, .. } => {
            if let Ok(v) = serde_json::from_slice::<Value>(bytes) {
                return Ok(v);
            }
            serde_norway::from_slice::<Value>(bytes).map_err(|e| PluginError::Parse(format!("failed to parse JSON/YAML document: {e}")))
        }
        Native::Object { value } => Ok(value.clone()),
        Native::ApiCall { params, .. } => Ok(params.clone()),
    }
}

/// Helper: deserialize a setting key from `AdapterEnv::settings`.
pub fn setting<T: serde::de::DeserializeOwned>(settings: &serde_json::Map<String, Value>, key: &str) -> Option<T> {
    settings.get(key).and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// Extract a string from `ManifestFeatures::extra`.
pub fn extra_str<'a>(extra: &'a BTreeMap<String, rightsizer_core::ScalarValue>, key: &str) -> Option<&'a str> {
    match extra.get(key) {
        Some(rightsizer_core::ScalarValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Extract a bool from `ManifestFeatures::extra`.
pub fn extra_bool(extra: &BTreeMap<String, rightsizer_core::ScalarValue>, key: &str) -> Option<bool> {
    match extra.get(key) {
        Some(rightsizer_core::ScalarValue::Bool(b)) => Some(*b),
        _ => None,
    }
}

/// Extract an unsigned integer from `ManifestFeatures::extra`.
pub fn extra_u64(extra: &BTreeMap<String, rightsizer_core::ScalarValue>, key: &str) -> Option<u64> {
    match extra.get(key) {
        Some(rightsizer_core::ScalarValue::Int(i)) if *i >= 0 => Some(*i as u64),
        _ => None,
    }
}

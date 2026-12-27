# Notices and attribution

## Trace data

The replay files contain adaptations of public datasets released under [Creative Commons Attribution 4.0 International](https://creativecommons.org/licenses/by/4.0/). Changes include function and request selection, owner grouping, identifier replacement, time reconstruction, unit conversion, memory and duration assignment, and the addition of executable workloads. [Workload construction](WORKLOAD.md) describes workload sampling and replay configuration. Keep the credits and license link with the data. No endorsement is implied.

- Microsoft, [Azure Functions 2019](https://github.com/Azure/AzurePublicDataset/blob/master/AzureFunctionsDataset2019.md), [dataset license](https://github.com/Azure/AzurePublicDataset/blob/master/LICENSE). Mohammad Shahrad, Rodrigo Fonseca, Inigo Goiri, Gohar Chaudhry, Paul Batum, Jason Cooke, Eduardo Laureano, Colby Tresness, Mark Russinovich and Ricardo Bianchini. [Serverless in the Wild](https://www.usenix.org/conference/atc20/presentation/shahrad), USENIX ATC 2020.
- Huawei Research UK, Systems Infrastructure Research lab and the Huawei YuanRong team. [Huawei Private 2023](https://github.com/sir-lab/data-release/blob/main/README_data_release_2023.md). [How Does It Function? Characterizing Long-term Trends in Production Serverless Workloads](https://doi.org/10.1145/3620678.3624783), SoCC 2023.
- Huawei Research UK, Systems Infrastructure Research lab and the Huawei YuanRong team. [Huawei Public 2025](https://github.com/sir-lab/data-release/blob/main/README_data_release_2025.md). [Serverless Cold Starts and Where to Find Them](https://doi.org/10.1145/3689031.3696073), EuroSys 2025. See the [Huawei release and license statement](https://github.com/sir-lab/data-release#readme).

## Software

Software rights remain with their respective holders. This notice grants no additional software rights. The CC BY 4.0 data terms apply to the trace adaptations. The [evaluation guide](EVALUATION_GUIDE.md#figures-710-main-comparison) lists the scheduling policies used in the experiments. This archive contains source and data. Builds obtain third-party packages separately.

| Dependency | Use and license reference |
| --- | --- |
| Go 1.27.5 | Builds the worker tools. [Go license](https://go.dev/LICENSE), BSD-style terms |
| containerd 2.4.3, including its shim | Private daemon and runtime API. [Apache 2.0](https://github.com/containerd/containerd/blob/main/LICENSE) |
| runc 1.6.0 | OCI runtime. [Apache 2.0](https://github.com/opencontainers/runc/blob/main/LICENSE) |
| RootlessKit 2.3.6 | Rootless namespaces. [Apache 2.0](https://github.com/rootless-containers/rootlesskit/blob/master/LICENSE) |
| Apache Kafka 3.9.1 | Broker and KRaft tools. [Apache 2.0 and component notices](https://github.com/apache/kafka/blob/3.9.1/LICENSE) |
| confluent-kafka 2.10.1 | Python client. [Apache 2.0](https://pypi.org/project/confluent-kafka/2.10.1/), bundled [librdkafka](https://github.com/confluentinc/librdkafka/blob/master/LICENSE) under BSD-style terms, plus the wheel's component notices |
| OpenJDK 17 | Java runtime. [GPL v2 with the Classpath exception where indicated](https://github.com/openjdk/jdk17u/blob/master/LICENSE) |
| OpenSSL 3, zlib | Static guest libraries. [Apache 2.0](https://openssl-library.org/source/license/) and [zlib terms](https://zlib.net/zlib_license.html) |
| libseccomp, uidmap and other Ubuntu packages | Host and build dependencies. Consult the LGPL-2.1 terms of [libseccomp](https://github.com/seccomp/libseccomp), [shadow](https://github.com/shadow-maint/shadow/blob/master/COPYING) and the package-specific copyright files. |

[Build sources](config/sources) and the [Kafka lock](src/kafka.lock.json) record versions and digests. The optional Ubuntu kit obtains distribution packages separately. Inspect each installed package's `usr/share/doc/<package>/copyright`, the wheel's `.dist-info/licenses/`, upstream LICENSE and NOTICE files and applicable source obligations before redistributing binaries or a prepared machine image. The CloudLab profile uses the portal's [geni-lib](https://docs.cloudlab.us/geni-lib.html). Local planning and example plotting use the Python standard library. The input and budget check also requires a C++17 compiler.

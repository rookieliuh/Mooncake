#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <limits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "tenant_id.h"
#include "error_code.h"

#include "Slab.h"
#include "ylt/struct_json/json_reader.h"
#include "ylt/struct_json/json_writer.h"
#include "ylt/struct_pack.hpp"

#ifdef STORE_USE_ETCD
#include "libetcd_wrapper.h"
#endif
namespace mooncake {

// Constants
static constexpr uint64_t WRONG_VERSION = 0;
static constexpr uint64_t DEFAULT_VALUE = UINT64_MAX;
static constexpr uint64_t ERRNO_BASE = DEFAULT_VALUE - 1000;

// Sequence ID comparison utilities for wrap-around safety.
// These functions use signed difference to correctly handle uint64_t overflow
// (from UINT64_MAX wrapping to 0). Assumes sequence IDs won't differ by more
// than 2^63, which is reasonable for practical systems.
//
// Example: If sequence_id wraps from UINT64_MAX to 0, then:
//   IsSequenceNewer(0, UINT64_MAX) = true  (0 is newer after wrap)
//   IsSequenceNewer(UINT64_MAX, 0) = false (UINT64_MAX is older before wrap)
//
// Note: We use 'inline' here to allow multiple definition but keep external
// linkage.
inline bool IsSequenceNewer(uint64_t a, uint64_t b) {
    // Cast to int64_t to get signed difference, then check if positive.
    // This correctly handles wrap-around: if a wrapped from UINT64_MAX to 0,
    // then (int64_t)(a - b) will be positive (assuming gap < 2^63).
    return static_cast<int64_t>(a - b) > 0;
}

inline bool IsSequenceOlder(uint64_t a, uint64_t b) {
    return static_cast<int64_t>(a - b) < 0;
}

inline bool IsSequenceEqual(uint64_t a, uint64_t b) { return a == b; }

inline bool IsSequenceNewerOrEqual(uint64_t a, uint64_t b) {
    return a == b || static_cast<int64_t>(a - b) > 0;
}

inline bool IsSequenceOlderOrEqual(uint64_t a, uint64_t b) {
    return a == b || static_cast<int64_t>(a - b) < 0;
}

// Cluster ID validation utilities.
//
// cluster_id is used to construct etcd key prefixes (e.g.
// "/oplog/<cluster_id>/..."). To avoid key-prefix injection / accidental
// cross-cluster overlap, we restrict the allowed characters to a conservative
// safe set. We validate the "component" form (without trailing slash). Trailing
// slashes should be normalized away before validation.
inline bool IsValidClusterIdComponent(const std::string& cluster_id) {
    if (cluster_id.empty()) {
        return false;
    }
    if (cluster_id.size() > 128) {
        return false;
    }
    for (unsigned char c : cluster_id) {
        const bool ok = (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') ||
                        (c >= 'a' && c <= 'z') || c == '_' || c == '-' ||
                        c == '.';
        if (!ok) {
            return false;
        }
    }
    return true;
}
static constexpr uint64_t DEFAULT_DEFAULT_KV_LEASE_TTL =
    10000;  // in milliseconds
static constexpr uint64_t DEFAULT_KV_SOFT_PIN_TTL_MS =
    30 * 60 * 1000;  // 30 minutes
static constexpr bool DEFAULT_ALLOW_EVICT_SOFT_PINNED_OBJECTS = true;
static constexpr double DEFAULT_EVICTION_RATIO = 0.05;
static constexpr double DEFAULT_EVICTION_HIGH_WATERMARK_RATIO = 0.90;
static constexpr double DEFAULT_NOF_EVICTION_RATIO = 0.05;
static constexpr double DEFAULT_NOF_EVICTION_HIGH_WATERMARK_RATIO = 0.90;
static constexpr int64_t DEFAULT_MASTER_VIEW_LEASE_TTL_SEC = 3;  // in seconds, old value is 5
static constexpr int64_t DEFAULT_CLIENT_LIVE_TTL_SEC = 10;       // in seconds
static constexpr int64_t DEFAULT_NOF_HEARTBEAT_INTERVAL_SEC = 10;

// Metrics reporter defaults (push master storage metrics to HA backend)
static constexpr bool DEFAULT_ENABLE_METRICS_REPORT_TO_BACKEND = false;
static constexpr int DEFAULT_METRICS_REPORT_INTERVAL_SEC = 5;
static constexpr int DEFAULT_METRICS_REPORT_LEASE_TTL_SEC = 10;
static constexpr uint32_t DEFAULT_NOF_HEARTBEAT_PROBE_TIMEOUT_MS = 1000;
static constexpr uint32_t DEFAULT_NOF_HEARTBEAT_FAILURES_THRESHOLD = 3;
static constexpr uint64_t DEFAULT_SNAPSHOT_INTERVAL_SEC =
    60 * 10;  // in seconds
static constexpr uint64_t DEFAULT_SNAPSHOT_CHILD_TIMEOUT_SEC =
    60 * 5;  // in seconds
static constexpr uint32_t DEFAULT_SNAPSHOT_RETENTION_COUNT =
    2;  // Keep 2 recent snapshots by default
static const std::string DEFAULT_SNAPSHOT_BACKUP_DIR = "";
constexpr const char* DEFAULT_CLUSTER_ID = "mooncake_cluster";
static const std::string DEFAULT_CXL_PATH = "/dev/dax0.0";
static const size_t DEFAULT_CXL_BASE = 0x100000000ULL;
static const size_t DEFAULT_CXL_SIZE = 8ULL * 1024 * 1024 * 1024;
constexpr const char* DEFAULT_ROOT_FS_DIR = "";
// default do not limit DFS usage, and use
// int64_t to make it compaitable to file metrics monitor
static const int64_t DEFAULT_GLOBAL_FILE_SEGMENT_SIZE =
    std::numeric_limits<int64_t>::max();
constexpr const char* PUT_NO_SPACE_HELPER_STR =  // A helpful string
    " due to insufficient space. Consider lowering "
    "eviction_high_watermark_ratio or mounting more segments.";
static constexpr uint64_t DEFAULT_PUT_START_DISCARD_TIMEOUT = 30;  // 30 seconds
static constexpr uint64_t DEFAULT_PUT_START_RELEASE_TIMEOUT =
    600;  // 10 minutes

// Task manager constants
static constexpr uint32_t DEFAULT_MAX_TOTAL_FINISHED_TASKS = 10000;
static constexpr uint32_t DEFAULT_MAX_TOTAL_PENDING_TASKS = 10000;
static constexpr uint32_t DEFAULT_MAX_TOTAL_PROCESSING_TASKS = 10000;
static constexpr uint64_t DEFAULT_PENDING_TASK_TIMEOUT_SEC =
    300;  // 0 to be no timeout
static constexpr uint64_t DEFAULT_PROCESSING_TASK_TIMEOUT_SEC =
    300;  // 0 to be no timeout
static constexpr uint32_t DEFAULT_MAX_RETRY_ATTEMPTS = 10;

/**
 * @brief Data type classification for objects stored in Mooncake Store.
 *
 * This allows the store to track what kind of data each object holds,
 * enabling future type-aware policies (eviction priority, replication
 * strategies, etc.). Defaults to UNKNOWN for backward compatibility.
 */
enum class ObjectDataType : uint8_t {
    UNKNOWN = 0,
    KVCACHE = 1,
    TENSOR = 2,
    WEIGHT = 3,
    SAMPLE = 4,
    ACTIVATION = 5,
    GRADIENT = 6,
    OPTIMIZER_STATE = 7,
    METADATA = 8,
    GENERAL = 9,
    // 10-255 reserved for future types
};

inline std::ostream& operator<<(std::ostream& os,
                                const ObjectDataType& type) noexcept {
    static const std::unordered_map<ObjectDataType, std::string_view>
        type_strings{{ObjectDataType::UNKNOWN, "UNKNOWN"},
                     {ObjectDataType::KVCACHE, "KVCACHE"},
                     {ObjectDataType::TENSOR, "TENSOR"},
                     {ObjectDataType::WEIGHT, "WEIGHT"},
                     {ObjectDataType::SAMPLE, "SAMPLE"},
                     {ObjectDataType::ACTIVATION, "ACTIVATION"},
                     {ObjectDataType::GRADIENT, "GRADIENT"},
                     {ObjectDataType::OPTIMIZER_STATE, "OPTIMIZER_STATE"},
                     {ObjectDataType::METADATA, "METADATA"},
                     {ObjectDataType::GENERAL, "GENERAL"}};

    auto it = type_strings.find(type);
    os << (it != type_strings.end() ? it->second : "UNKNOWN");
    return os;
}

// Forward declarations
class BufferAllocatorBase;
class CachelibBufferAllocator;
class OffsetBufferAllocator;
class AllocatedBuffer;
class Replica;

// Type aliases for improved readability and type safety
using ObjectKey = std::string;
using Version = uint64_t;
using SegmentId = int64_t;
using TaskID = int64_t;
using BufHandleList = std::vector<std::shared_ptr<AllocatedBuffer>>;
// using ReplicaList = std::vector<ReplicaInfo>;
using ReplicaList = std::unordered_map<uint32_t, Replica>;
using BufferResources =
    std::map<SegmentId, std::vector<std::shared_ptr<BufferAllocatorBase>>>;
// Mapping between c++ and go types
#ifdef STORE_USE_ETCD
using EtcdRevisionId = GoInt64;
using ViewVersionId = EtcdRevisionId;
using EtcdLeaseId = GoInt64;
#else
using EtcdRevisionId = int64_t;
using ViewVersionId = int64_t;
using EtcdLeaseId = int64_t;
#endif

using UUID = std::pair<uint64_t, uint64_t>;

using SerializedByte = uint8_t;  // Used as basic unit of serialized data
static_assert(sizeof(SerializedByte) == 1,
              "SerializedByte must be exactly 1 byte in size");

// Configuration dictionary type for setup_internal
using ConfigDict = std::unordered_map<std::string, std::string>;

// Store client configuration keys
constexpr const char* CONFIG_KEY_LOCAL_HOSTNAME = "local_hostname";
constexpr const char* CONFIG_KEY_METADATA_SERVER = "metadata_server";
constexpr const char* CONFIG_KEY_GLOBAL_SEGMENT_SIZE = "global_segment_size";
constexpr const char* CONFIG_KEY_LOCAL_BUFFER_SIZE = "local_buffer_size";
constexpr const char* CONFIG_KEY_PROTOCOL = "protocol";
constexpr const char* CONFIG_KEY_RDMA_DEVICES = "rdma_devices";
constexpr const char* CONFIG_KEY_UB_NUMA_NODES = "ub_numa_nodes";
constexpr const char* CONFIG_KEY_MASTER_SERVER_ADDR = "master_server_addr";
constexpr const char* CONFIG_KEY_IPC_SOCKET_PATH = "ipc_socket_path";
constexpr const char* CONFIG_KEY_TENANT_ID = "tenant_id";
constexpr const char* CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER =
    "enable_client_http_server";
constexpr const char* CONFIG_KEY_CLIENT_HTTP_PORT = "client_http_port";

// Store client configuration defaults
static constexpr size_t DEFAULT_GLOBAL_SEGMENT_SIZE = 1024 * 1024 * 16;  // 16MB
static constexpr size_t DEFAULT_LOCAL_BUFFER_SIZE = 1024 * 1024 * 16;    // 16MB
constexpr const char* DEFAULT_PROTOCOL = "tcp";
constexpr const char* DEFAULT_MASTER_SERVER_ADDR = "127.0.0.1:50051";
static constexpr int DEFAULT_CLIENT_HTTP_PORT = 9300;

struct OffloadTaskItem {
    std::string tenant_id;
    std::string key;
    int64_t size;

    bool operator==(const OffloadTaskItem& other) const {
        return tenant_id == other.tenant_id && key == other.key &&
               size == other.size;
    }
};
YLT_REFL(OffloadTaskItem, tenant_id, key, size);

struct PromotionTaskItem {
    std::string tenant_id;
    std::string key;
    int64_t size;

    bool operator==(const PromotionTaskItem& other) const {
        return tenant_id == other.tenant_id && key == other.key &&
               size == other.size;
    }
};
YLT_REFL(PromotionTaskItem, tenant_id, key, size);

struct RemoveTaskItem {
    std::string tenant_id;
    std::string key;

    bool operator==(const RemoveTaskItem& other) const {
        return tenant_id == other.tenant_id && key == other.key;
    }
};
YLT_REFL(RemoveTaskItem, tenant_id, key);

// Store client configuration validation limits
static constexpr size_t MIN_SEGMENT_SIZE = 1024;                          // 1KB
static constexpr size_t MAX_SEGMENT_SIZE = 1024ULL * 1024 * 1024 * 1024;  // 1TB

inline std::ostream& operator<<(std::ostream& os, const UUID& uuid) noexcept {
    os << uuid.first << "-" << uuid.second;
    return os;
}

/**
 * @brief Convert UUID to string representation
 * @param uuid The UUID to convert
 * @return String representation of the UUID in format "first-second"
 */
std::string UuidToString(const UUID& uuid);

/**
 * @brief Convert string representation back to UUID
 * @param str String representation of UUID in format "first-second"
 * @param uuid Output parameter for the parsed UUID
 * @return true if parsing succeeded, false otherwise
 */
bool StringToUuid(const std::string& str, UUID& uuid);

UUID generate_uuid();

/**
 * @brief Error codes for various operations in the system
 */
// ErrorCode is defined in error_code.h.

int32_t toInt(ErrorCode errorCode) noexcept;
ErrorCode fromInt(int32_t errorCode) noexcept;

const std::string& toString(ErrorCode errorCode) noexcept;

inline std::ostream& operator<<(std::ostream& os,
                                const ErrorCode& errorCode) noexcept {
    return os << toString(errorCode);
}

struct SerializationError {
    ErrorCode code;
    std::string message;

    SerializationError(ErrorCode c, const std::string& msg)
        : code(c), message(msg) {}

    // Construct from ErrorCode
    explicit SerializationError(ErrorCode c) : code(c), message(toString(c)) {}
};

/**
 * @brief Represents a contiguous memory region
 */
struct Slice {
    void* ptr{nullptr};
    size_t size{0};
};

const static uint64_t kMinSliceSize = facebook::cachelib::Slab::kMinAllocSize;
const static uint64_t kMaxSliceSize =
    facebook::cachelib::Slab::kSize - 16;  // should be lower than limit

/**
 * @brief Represents a contiguous memory region
 */
struct Segment {
    UUID id{0, 0};
    std::string name{};  // Logical segment name used for preferred allocation
    uintptr_t base{0};
    size_t size{0};
    // TE p2p endpoint (ip:port) for transport-only addressing
    std::string te_endpoint{};
    std::string protocol;
    std::string host_id{};
    // 物理介质标识，由 client 在 MountSegment 时从 location 参数提取并上报
    // （如 "cpu:0" / "cuda:0" / "ssd:0"）。PublishSegmentOwnerForCvm 优先用
    // 此值填充 SegmentDescriptor.medium，缺省回退 master 的
    // --cvm_segment_default_medium。支持混合介质集群：不同 segment 可上报
    // 不同 medium，planner 按 profile.required_medium 自动过滤。
    std::string medium{};
    Segment() = default;
};
YLT_REFL(Segment, id, name, base, size, te_endpoint, protocol, host_id, medium);

/**
 * @brief Allocation strategy type for segment allocation
 */
enum class AllocationStrategyType {
    RANDOM = 0,            // Pure random allocation
    FREE_RATIO_FIRST,      // Free-ratio-first allocation
    CXL,                   // CXL-specific allocation
    SSD_FREE_RATIO_FIRST,  // SSD free-ratio-first allocation
    LOCAL_FIRST            // Prefer local host before ordered remote fallback
};

/**
 * @brief Represents a contiguous NoF ssd region
 */
struct NoFSegment {
    UUID id{0, 0};
    std::string name{};  // Logical segment name used for preferred allocation
    uintptr_t base{0};
    size_t size{0};
    // TE p2p endpoint (ip:port) for transport-only addressing
    std::string te_endpoint{};
    NoFSegment() = default;
};
YLT_REFL(NoFSegment, id, name, base, size, te_endpoint);

/**
 * @brief Client status from the master's perspective
 */
enum class ClientStatus {
    UNDEFINED = 0,  // Uninitialized
    OK,             // Client is alive, no need to remount for now
    NEED_REMOUNT,   // Ping ttl expired, or the first time connect to master,
                    // so need to remount
};

/**
 * @brief Stream operator for ClientStatus
 */
inline std::ostream& operator<<(std::ostream& os,
                                const ClientStatus& status) noexcept {
    static const std::unordered_map<ClientStatus, std::string_view>
        status_strings{{ClientStatus::UNDEFINED, "UNDEFINED"},
                       {ClientStatus::OK, "OK"},
                       {ClientStatus::NEED_REMOUNT, "NEED_REMOUNT"}};

    os << (status_strings.count(status) ? status_strings.at(status)
                                        : "UNKNOWN");
    return os;
}

enum class BufferAllocatorType {
    CACHELIB = 0,  // CachelibBufferAllocator
    OFFSET = 1,    // OffsetBufferAllocator
};

/**
 * @brief Stream operator for BufferAllocatorType
 */
inline std::ostream& operator<<(std::ostream& os,
                                const BufferAllocatorType& type) noexcept {
    static const std::unordered_map<BufferAllocatorType, std::string_view>
        type_strings{{BufferAllocatorType::CACHELIB, "CACHELIB"},
                     {BufferAllocatorType::OFFSET, "OFFSET"}};

    os << (type_strings.count(type) ? type_strings.at(type) : "UNKNOWN");
    return os;
}

struct StorageObjectMetadata {
    int64_t bucket_id;
    int64_t offset;
    int64_t key_size;
    int64_t data_size;
    std::string transport_endpoint;
    YLT_REFL(StorageObjectMetadata, bucket_id, offset, key_size, data_size,
             transport_endpoint);
};

}  // namespace mooncake

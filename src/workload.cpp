#include "workload.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <openssl/evp.h>
#include <zlib.h>

namespace workload {
namespace {

using Byte = unsigned char;
using U32 = std::uint32_t;
using U64 = std::uint64_t;
using View = std::string_view;
constexpr std::size_t MiB = 1u << 20;

constexpr std::array<const char*, count> labels{
    "Format", "REST", "Float", "MatMul", "Primes", "Image", "JSON", "Pyaes", "Chameleon"
};

U64 mix(U64 n) {
    n += 0x9e3779b97f4a7c15ULL;
    n = (n ^ (n >> 30)) * 0xbf58476d1ce4e5b9ULL;
    n = (n ^ (n >> 27)) * 0x94d049bb133111ebULL;
    return n ^ (n >> 31);
}

U32 read32(const Byte* p) {
    return U32(p[0]) | (U32(p[1]) << 8) | (U32(p[2]) << 16) | (U32(p[3]) << 24);
}

U32 digest(View data) {
    return static_cast<U32>(crc32(0, reinterpret_cast<const Byte*>(data.data()),
                                 static_cast<uInt>(data.size())));
}

void append_number(std::string& dst, U32 n) {
    char buffer[10];  // 2^32 - 1 fits in ten digits.
    const auto end = std::to_chars(buffer, buffer + sizeof(buffer), n).ptr;
    dst.append(buffer, static_cast<std::size_t>(end - buffer));
}

U32 consume_number(View& input) {
    U32 value = 0;
    const auto res = std::from_chars(input.data(), input.data() + input.size(), value);
    if (res.ec != std::errc{}) throw std::runtime_error("expected unsigned integer");
    input.remove_prefix(static_cast<std::size_t>(res.ptr - input.data()));
    return value;
}

void consume_literal(View& input, View literal) {
    if (input.substr(0, literal.size()) != literal) throw std::runtime_error("invalid field");
    input.remove_prefix(literal.size());
}

class Corpus {
    std::size_t length;
    std::unique_ptr<Byte[]> bytes;

public:
    Corpus(U64 key, int mib) : length(std::size_t(mib) * MiB), bytes(new Byte[length]) {
        constexpr std::size_t block = 65536;
        std::array<Byte, block> tile{};

        for (std::size_t i = 0; i < block; i += 8) {
            const U64 x = mix(key + i % 16384);
            for (int b = 0; b < 8; ++b)
                tile[i + b] = static_cast<Byte>(x >> (8 * b));
        }
        uLongf encoded_size = compressBound(block);
        std::vector<Byte> encoded(encoded_size);
        if (compress2(encoded.data(), &encoded_size, tile.data(), block, Z_BEST_SPEED) != Z_OK)
            throw std::runtime_error("fixture compression failed");
        for (std::size_t offset = 0; offset < length; offset += block) {
            Byte* part = bytes.get() + offset;
            uLongf decoded = block;
            if (uncompress(part, &decoded, encoded.data(), encoded_size) != Z_OK || decoded != block)
                throw std::runtime_error("fixture decompression failed");
            for (std::size_t j = 0; j < block; j += 16384) {
                const U64 salt = mix(key ^ (offset + j));
                for (std::size_t k = j; k < j + 16384; k += 8) {
                    U64 word;
                    std::memcpy(&word, part + k, sizeof(word));
                    word ^= salt;
                    std::memcpy(part + k, &word, sizeof(word));
                }
            }
        }
    }

    const Byte* window(U64 key, std::size_t n) const {
        if (n > length) throw std::out_of_range("request exceeds corpus");
        return bytes.get() + key % (length - n + 1);
    }
};

U64 format_events(const Corpus& corpus, U64 key) {
    constexpr int rows = 2048;
    const Byte* row = corpus.window(key, 16 * rows);
    std::string body;
    body.reserve(rows * 72);
    for (int i = 0; i < rows; ++i, row += 16) {
        const unsigned seconds = read32(row) % 86400;
        const unsigned cents = read32(row + 12);
        char line[96];
        const int n = std::snprintf(line, sizeof(line),
            "%02u:%02u:%02u,acct-%08x,%010u,%u.%02u\n",
            seconds / 3600, seconds / 60 % 60, seconds % 60,
            static_cast<unsigned>(read32(row + 4)), static_cast<unsigned>(read32(row + 8)),
            cents / 100, cents % 100);
        if (n < 0 || std::size_t(n) >= sizeof(line)) throw std::runtime_error("format error");
        body.append(line, std::size_t(n));
    }
    return digest(body);
}

U64 rest_catalogue(const Corpus& corpus, U64 key) {
    constexpr int records = 16384;
    const Byte* table = corpus.window(key, records * 16);
    std::string body;
    body.reserve(records * 40);
    for (int page = 0; page < 32; ++page) {
        const U64 query = mix(key + page);
        std::string path = "GET /v1/books?offset=";
        append_number(path, U32(query) % (records - 256));
        path += "&price_lt=";
        append_number(path, 5000 + U32(query >> 32) % 1000);

        View request(path);
        consume_literal(request, "GET /v1/books?offset=");
        const U32 start = consume_number(request);
        consume_literal(request, "&price_lt=");
        const U32 ceiling = consume_number(request);
        if (!request.empty() || start > records - 256) throw std::runtime_error("bad query");
        body += "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n[";
        bool first = true;
        for (U32 id = start; id < start + 256; ++id) {
            const Byte* row = table + id * 16;
            U32 price = read32(row + 4) % 10000;
            if (price >= ceiling || !row[8]) continue;
            if (!first) body.push_back(',');
            body += "{\"id\":";
            append_number(body, read32(row));
            body += ",\"price\":";
            append_number(body, price);
            body += ",\"available\":";
            append_number(body, row[8]);
            body.push_back('}');
            first = false;
        }
        body += "]\n";
    }
    return digest(body);
}

U64 polar_coordinates(const Corpus& corpus, U64 key) {
    constexpr int n = 32768;
    const Byte* samples = corpus.window(key, 8 * n);
    double x = 0, y = 0;
    for (int i = 0; i < n; ++i, samples += 8) {
        const double theta = double(read32(samples)) * (6.283185307179586 / 4294967296.);
        const double radius = std::sqrt(double(read32(samples + 4)));
        x += std::cos(theta) * radius;
        y += std::sin(theta) * radius;
    }
    return mix(static_cast<U64>(std::llround(x))) ^ static_cast<U64>(std::llround(y));
}

U64 matrix_product(const Corpus& corpus, U64 key) {
    constexpr int n = 128;
    const Byte* p = corpus.window(key, 2 * n * n);
    std::array<std::int32_t, n*n> a, b, c{};
    for (int i = 0; i < n*n; ++i) {
        a[i] = p[i] - 128;
        b[i] = p[i + n*n] - 128;
    }
    for (int i = 0; i < n; ++i)
        for (int k = 0; k < n; ++k)
            for (int j = 0; j < n; ++j)
                c[i*n+j] += a[i*n+k] * b[k*n+j];
    return crc32(0, reinterpret_cast<const Byte*>(c.data()), sizeof(c));
}

std::vector<unsigned> small_primes() {
    std::array<bool, 3163> composite{};
    std::vector<unsigned> primes;
    for (unsigned i = 2; i < composite.size(); ++i) {
        if (composite[i]) continue;
        primes.push_back(i);
        for (unsigned j = i*i; j < composite.size(); j += i) composite[j] = true;
    }
    return primes;
}

U64 count_primes(const Corpus& corpus, U64 key, const std::vector<unsigned>& primes) {
    constexpr int n = 8192;
    const Byte* row = corpus.window(key, 4 * n);
    U64 found = 0;
    U32 sum = 0;
    for (int i = 0; i < n; ++i, row += 4) {
        const unsigned x = read32(row) % 10000000;
        bool prime = x >= 2;
        for (unsigned p : primes) {
            if (p*p > x) break;
            if (x % p == 0) { prime = false; break; }
        }
        if (prime) { ++found; sum += x; }
    }
    return (found << 32) | sum;
}

U64 image_edges(const Corpus& corpus, U64 key) {
    constexpr int w = 320, h = 240;
    const Byte* rgb = corpus.window(key, 4 * w * h * 3);
    std::array<Byte, w*h> gray;
    std::array<U32, 256> histogram{};
    auto luma = [](const Byte* p) { return 77*p[0] + 150*p[1] + 29*p[2]; };
    for (int y = 0; y < h; ++y) {
        for (int x = 0; x < w; ++x) {
            const Byte* p = rgb + (y*2*w + x) * 6;
            gray[y*w+x] = Byte((luma(p) + luma(p+3) +
                              luma(p+6*w) + luma(p+6*w+3)) >> 10);
        }
    }
    for (int y = 1; y < h-1; ++y) {
        for (int x = 1; x < w-1; ++x) {
            const Byte* p = gray.data() + y*w + x;
            int gx = p[-w+1] - p[-w-1] + 2*(p[1] - p[-1]) + p[w+1] - p[w-1];
            int gy = p[w-1] - p[-w-1] + 2*(p[w] - p[-w]) + p[w+1] - p[-w+1];
            ++histogram[(std::abs(gx) + std::abs(gy)) >> 3];
        }
    }
    return crc32(0, reinterpret_cast<const Byte*>(histogram.data()), sizeof(histogram));
}

U64 json_centroid(const Corpus& corpus, U64 key) {
    constexpr int n = 4096;
    const Byte* p = corpus.window(key, n * 12);
    std::string doc = "{\"coordinates\":[";
    doc.reserve(n * 48);
    for (int i = 0; i < n; ++i, p += 12) {
        if (i) doc.push_back(',');
        doc += "{\"x\":";
        append_number(doc, read32(p) % 100000);
        doc += ",\"y\":";
        append_number(doc, read32(p+4) % 100000);
        doc += ",\"z\":";
        append_number(doc, read32(p+8) % 100000);
        doc.push_back('}');
    }
    doc += "]}";

    View data(doc);
    consume_literal(data, "{\"coordinates\":[");
    std::array<U64, 3> totals{};
    for (int i = 0; i < n; ++i) {
        if (i) consume_literal(data, ",");
        consume_literal(data, "{\"x\":");
        totals[0] += consume_number(data);
        consume_literal(data, ",\"y\":");
        totals[1] += consume_number(data);
        consume_literal(data, ",\"z\":");
        totals[2] += consume_number(data);
        consume_literal(data, "}");
    }
    consume_literal(data, "]}");
    if (!data.empty()) throw std::runtime_error("unconsumed JSON");
    return mix(totals[0]/n) ^ mix(totals[1]/n) ^ mix(totals[2]/n) ^ digest(doc);
}

U64 aes_ctr(const Corpus& corpus, U64 key) {
    constexpr std::size_t n = 768 * 1024;
    const Byte* plaintext = corpus.window(key, n);
    std::array<Byte,16> benchmark_key{}, iv{};
    for (unsigned j = 0; j < iv.size(); ++j) {
        benchmark_key[j] = Byte(j);
        iv[j] = Byte(mix(key + j));
    }
    using Context = std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)>;
    Context ctx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free);
    std::unique_ptr<Byte[]> out(new Byte[n + EVP_MAX_BLOCK_LENGTH]);
    int written = 0, tail = 0;
    if (!ctx || EVP_EncryptInit_ex(ctx.get(), EVP_aes_128_ctr(), nullptr, benchmark_key.data(), iv.data()) != 1 ||
        EVP_EncryptUpdate(ctx.get(), out.get(), &written, plaintext, n) != 1 ||
        EVP_EncryptFinal_ex(ctx.get(), out.get() + written, &tail) != 1 ||
        written + tail != int(n)) {
        throw std::runtime_error("AES-CTR benchmark failed");
    }
    const U32 checksum = static_cast<U32>(crc32(0, out.get(), n));
    if (EVP_DecryptInit_ex(ctx.get(), EVP_aes_128_ctr(), nullptr, benchmark_key.data(), iv.data()) != 1 ||
        EVP_DecryptUpdate(ctx.get(), out.get(), &written, out.get(), n) != 1 ||
        EVP_DecryptFinal_ex(ctx.get(), out.get() + written, &tail) != 1 ||
        written + tail != int(n) || std::memcmp(out.get(), plaintext, n) != 0) {
        throw std::runtime_error("AES-CTR round trip failed");
    }
    return checksum;
}

struct Token { View text; View field; };

std::vector<Token> compile_template() {
    View source = "<tr data-id=\"${id}\"><td>${name}</td><td>${stock}</td><td>${price}</td></tr>\n";
    std::vector<Token> tokens;
    for (;;) {
        const auto first = source.find("${");
        if (first == View::npos) {
            tokens.push_back({source, {}});
            break;
        }
        const auto last = source.find('}', first + 2);
        if (last == View::npos) throw std::runtime_error("unterminated template expression");
        tokens.push_back({source.substr(0, first), source.substr(first+2, last-first-2)});
        source.remove_prefix(last+1);
    }
    return tokens;
}

U64 render_catalogue(const Corpus& corpus, U64 key, const std::vector<Token>& tokens) {
    constexpr int n = 2048;
    constexpr View alphabet = "abcdefghijklmnopqrstuvwxyz ABCDEFGHIJKLMNOPQRSTUVWXYZ<&>01234567";
    static_assert(alphabet.size() == 64);
    const Byte* row = corpus.window(key, 32 * n);
    std::string page = "<!doctype html><html><body><table>";
    page.reserve(n * 128);
    for (int i = 0; i < n; ++i, row += 32) {
        for (const auto& token : tokens) {
            page.append(token.text);
            if (token.field == "id") append_number(page, read32(row));
            else if (token.field == "stock") append_number(page, row[4]);
            else if (token.field == "price") append_number(page, read32(row+6) % 100000);
            else if (token.field == "name") {
                for (int j = 10; j < 32; ++j) {
                    char c = alphabet[row[j] & 63];
                    if (c == '&') page += "&amp;";
                    else if (c == '<') page += "&lt;";
                    else if (c == '>') page += "&gt;";
                    else page.push_back(c);
                }
            } else if (!token.field.empty()) throw std::runtime_error("unknown template expression");
        }
    }
    page += "</table></body></html>";
    return digest(page);
}

}  // namespace

const char* name(int kind) {
    if (kind < 0 || kind >= count) throw std::out_of_range("invalid workload kind");
    return labels[kind];
}

struct Handler::Impl {
    int kind;
    U64 seed;
    Corpus corpus;
    std::vector<unsigned> primes;
    std::vector<Token> tokens;

    Impl(int k, U32 id, int mib) : kind(k), seed(mix((U64(k) << 32) | id)), corpus(seed, mib) {
        if (kind == 4) primes = small_primes();
        if (kind == 8) tokens = compile_template();
        if (kind == 7 && OPENSSL_init_crypto(OPENSSL_INIT_NO_LOAD_CONFIG, nullptr) != 1)
            throw std::runtime_error("OpenSSL startup failed");
    }

    U64 batch(U64 key) const {
        switch (kind) {
            case 0: return format_events(corpus, key);
            case 1: return rest_catalogue(corpus, key);
            case 2: return polar_coordinates(corpus, key);
            case 3: return matrix_product(corpus, key);
            case 4: return count_primes(corpus, key, primes);
            case 5: return image_edges(corpus, key);
            case 6: return json_centroid(corpus, key);
            case 7: return aes_ctr(corpus, key);
            case 8: return render_catalogue(corpus, key, tokens);
            default: throw std::logic_error("unknown workload");
        }
    }
};

Handler::Handler(int kind, U32 function_id, int data_mib) {
    name(kind);
    if (data_mib < 1 || data_mib > 1024)
        throw std::out_of_range("data_mib must be in [1,1024]");
    impl_ = std::make_unique<Impl>(kind, function_id, data_mib);
}

Handler::~Handler() = default;
Handler::Handler(Handler&&) noexcept = default;
Handler& Handler::operator=(Handler&&) noexcept = default;

U64 Handler::run(U64 request_id, int scale) {
    if (scale < 1) throw std::out_of_range("scale must be positive");
    if (!impl_) throw std::logic_error("handler has been moved");
    const U64 request = mix(request_id ^ impl_->seed);
    U64 result = request;
    for (int i = 0; i < scale; ++i)
        result = mix(result ^ impl_->batch(mix(request + i)));
    return result;
}

}  // namespace workload

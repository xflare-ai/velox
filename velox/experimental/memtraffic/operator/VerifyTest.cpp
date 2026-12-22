// Test-only detached Ed25519 verifier. No launcher or acquisition entry point.
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <fstream>
#include <iterator>
#include <string>

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  BIO* input = BIO_new_file(argv[1], "r");
  if (!input) return 2;
  EVP_PKEY* key = PEM_read_bio_PUBKEY(input, nullptr, nullptr, nullptr);
  BIO_free(input);
  std::ifstream stream(argv[2], std::ios::binary);
  std::string data(std::istreambuf_iterator<char>{stream}, {});
  EVP_MD_CTX* ctx = EVP_MD_CTX_new();
  auto bytes = reinterpret_cast<const unsigned char*>(data.data());
  bool ok = key && ctx && EVP_PKEY_is_a(key, "ED25519") && data.size() > 64 &&
      EVP_DigestVerifyInit(ctx, nullptr, nullptr, nullptr, key) == 1 &&
      EVP_DigestVerify(ctx, bytes, 64, bytes + 64, data.size() - 64) == 1;
  EVP_MD_CTX_free(ctx);
  EVP_PKEY_free(key);
  return ok ? 0 : 1;
}

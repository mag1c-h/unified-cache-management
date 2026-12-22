/**
 * MIT License
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd. All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 * */
#include "proxy_codec.h"
#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <string>
#include <vector>
#include "status/status.h"
#include "type/block.h"

namespace UC::Proxy::Codec {
namespace {

BlockId KeyOf(std::uint8_t seed)
{
    BlockId id;
    id.bytes[0] = static_cast<std::byte>(seed);
    return id;
}

Grant GrantOf(std::uint8_t seed)
{
    Grant grant;
    grant.bytes[0] = static_cast<std::byte>(seed);
    return grant;
}

std::string BlobOf(const std::vector<BlockId>& ids)
{
    std::string blob(ids.size() * kRowBytes, '\0');
    EncodeBlockIds(ids, blob.data());
    return blob;
}

std::string GrantBlobOf(const std::vector<Grant>& grants)
{
    std::string blob(grants.size() * kRowBytes, '\0');
    EncodeGrants(grants, blob.data());
    return blob;
}

std::vector<std::uint8_t> MaskOf(const std::vector<BlockId>& request,
                                 const std::vector<BlockId>& planKeys)
{
    std::vector<std::uint8_t> mask(request.size(), 0);
    EXPECT_EQ(DeriveMask(BlobOf(request), planKeys, mask.data()), Status::Ok());
    return mask;
}

TEST(CodecTest, BlockIdsRoundTripThroughTheBlob)
{
    const std::vector<BlockId> ids = {KeyOf(1), KeyOf(2), KeyOf(3)};
    auto decoded = DecodeBlockIds(BlobOf(ids));
    ASSERT_TRUE(decoded.HasValue());
    EXPECT_EQ(decoded.Value(), ids);
}

TEST(CodecTest, AnEmptyBlobDecodesToNoIds)
{
    auto decoded = DecodeBlockIds("");
    ASSERT_TRUE(decoded.HasValue());
    EXPECT_TRUE(decoded.Value().empty());
}

TEST(CodecTest, APartialRowOfBlockIdsIsRejected)
{
    auto decoded = DecodeBlockIds(std::string(kRowBytes - 1, 'x'));
    ASSERT_FALSE(decoded.HasValue());
    EXPECT_EQ(decoded.Error(), Status::InvalidParam());
}

TEST(CodecTest, GrantsRoundTripAndPairWithTheirKeys)
{
    const std::vector<Grant> grants = {GrantOf(1), GrantOf(2)};
    auto decoded = DecodeGrants(GrantBlobOf(grants), grants.size());
    ASSERT_TRUE(decoded.HasValue());
    EXPECT_EQ(decoded.Value().size(), grants.size());
    EXPECT_EQ(std::memcmp(decoded.Value().data(), grants.data(), grants.size() * kRowBytes), 0);

    /* Empty grants pair with any key count: the stateless common case. */
    auto empty = DecodeGrants("", grants.size());
    ASSERT_TRUE(empty.HasValue());
    EXPECT_TRUE(empty.Value().empty());
}

TEST(CodecTest, MisalignedOrUnpairedGrantsAreRejected)
{
    ASSERT_FALSE(DecodeGrants(std::string(kRowBytes - 1, 'x'), 1).HasValue());

    const std::vector<Grant> three = {GrantOf(1), GrantOf(2), GrantOf(3)};
    auto unpaired = DecodeGrants(GrantBlobOf(three), 2);
    ASSERT_FALSE(unpaired.HasValue());
    EXPECT_EQ(unpaired.Error(), Status::InvalidParam());
}

TEST(CodecTest, EveryAcceptedPositionIsMaskedOne)
{
    const std::vector<BlockId> request = {KeyOf(1), KeyOf(2), KeyOf(3)};
    EXPECT_EQ(MaskOf(request, request), (std::vector<std::uint8_t>{1, 1, 1}));
}

TEST(CodecTest, DeclinedPositionsAreMaskedZero)
{
    const std::vector<BlockId> request = {KeyOf(1), KeyOf(2), KeyOf(3)};
    EXPECT_EQ(MaskOf(request, {KeyOf(1), KeyOf(3)}), (std::vector<std::uint8_t>{1, 0, 1}));
}

TEST(CodecTest, ADuplicateIsFoldedIntoItsFirstPosition)
{
    const std::vector<BlockId> request = {KeyOf(1), KeyOf(1), KeyOf(2)};
    EXPECT_EQ(MaskOf(request, {KeyOf(1), KeyOf(2)}), (std::vector<std::uint8_t>{1, 0, 1}));
}

TEST(CodecTest, TheMaskOfNothingOverNothingIsEmpty)
{
    std::vector<std::uint8_t> mask;
    EXPECT_EQ(DeriveMask("", {}, mask.data()), Status::Ok());
}

TEST(CodecTest, APlanNotDrawnFromTheRequestIsRejected)
{
    std::vector<std::uint8_t> one(1);
    EXPECT_EQ(DeriveMask(BlobOf({KeyOf(1)}), {KeyOf(2)}, one.data()), Status::InvalidParam());
    EXPECT_EQ(DeriveMask(BlobOf({KeyOf(1)}), {KeyOf(1), KeyOf(1)}, one.data()),
              Status::InvalidParam());
    std::vector<std::uint8_t> two(2);
    EXPECT_EQ(DeriveMask(BlobOf({KeyOf(1), KeyOf(2)}), {KeyOf(2), KeyOf(1)}, two.data()),
              Status::InvalidParam());
    EXPECT_EQ(DeriveMask(std::string(kRowBytes - 1, 'x'), {}, one.data()), Status::InvalidParam());
}

}  // namespace
}  // namespace UC::Proxy::Codec

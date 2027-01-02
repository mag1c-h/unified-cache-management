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
#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include "store.h"

namespace UC::Store {

namespace CacheCodec {

namespace Details {

constexpr std::uint32_t kGrantFlagReady = 0x80000000;
constexpr std::uint32_t kGrantFlagClaim = 0x40000000;

#pragma pack(push, 1)
struct GrantInner {
    std::uint32_t slot{0};
    std::uint32_t flags{0};
    std::uint8_t version{0};
    std::array<std::byte, 7> reserved{};
};
#pragma pack(pop)
static_assert(sizeof(GrantInner) == sizeof(Grant), "GrantInner must be the same size as Grant");

}  // namespace Details

inline Grant EncodeGrant(std::uint32_t slot, bool ready, bool claim, std::uint8_t version)
{
    using namespace Details;
    GrantInner inner;
    inner.slot = slot;
    if (ready) { inner.flags |= kGrantFlagReady; }
    if (claim) { inner.flags |= kGrantFlagClaim; }
    inner.version = version;
    Grant grant;
    std::memcpy(grant.bytes.data(), &inner, sizeof(inner));
    return grant;
}

inline void DecodeGrant(const Grant& grant, std::uint32_t& slot, bool& ready, bool& claim,
                        std::uint8_t& version)
{
    using namespace Details;
    GrantInner inner;
    std::memcpy(&inner, grant.bytes.data(), sizeof(inner));
    slot = inner.slot;
    version = inner.version;
    ready = (inner.flags & kGrantFlagReady) != 0;
    claim = (inner.flags & kGrantFlagClaim) != 0;
}

}  // namespace CacheCodec

}  // namespace UC::Store

#pragma once

namespace AH
{

/// ArrowHouse only needs the PODArray padding constant from ClickHouse Core/Defines.h.
static constexpr auto PADDING_FOR_SIMD = 64;

}

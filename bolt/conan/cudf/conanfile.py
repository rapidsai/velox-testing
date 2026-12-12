# SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION.
# SPDX-License-Identifier: Apache-2.0

"""Conan recipe that repackages the prebuilt RAPIDS libcudf 25.06 (CUDA 12) wheels.

Bolt's ``enable_cudf`` option requires ``cudf/25.06``, which is not on Conan Center. This recipe
merges the libcudf, librmm, libkvikio and rapids_logger wheels from pypi.nvidia.com into one
install prefix and leaves CMake discovery to the configs that ship in the wheels, so that
``find_package(cudf CONFIG)`` resolves cudf, rmm, rapids_logger, CCCL, cuco and nvtx3 exactly as
it would in a RAPIDS install. The libraries are built against libstdc++, so the consumer must use
``compiler.libcxx=libstdc++11`` and a CUDA 12 toolkit must be available at build and run time.

Export it into the local cache before building Bolt:

    conan export bolt/conan/cudf --version 25.06
"""

import os

from conan import ConanFile
from conan.errors import ConanInvalidConfiguration
from conan.tools.files import copy, get

required_conan_version = ">=2.0"

_NVIDIA_INDEX = "https://pypi.nvidia.com"
_PYPI_FILES = "https://files.pythonhosted.org/packages"

# (package directory inside the wheel, URL, sha256) for each architecture.
_WHEELS = {
    "x86_64": [
        (
            "libcudf",
            f"{_NVIDIA_INDEX}/libcudf-cu12/libcudf_cu12-25.6.0-py3-none-manylinux_2_28_x86_64.whl",
            "8f4be686957c20778080e4fe443a2adfa0ac97bcd39171750ac562803f510e8a",
        ),
        (
            "librmm",
            f"{_NVIDIA_INDEX}/librmm-cu12/librmm_cu12-25.6.0-py3-none-manylinux_2_24_x86_64.manylinux_2_28_x86_64.whl",
            "391c11f0069b693cf6b80660bf43d6ebec9ad7260f04027bcf3f69ab2fa3523c",
        ),
        (
            "libkvikio",
            f"{_NVIDIA_INDEX}/libkvikio-cu12/libkvikio_cu12-25.6.0-py3-none-manylinux_2_28_x86_64.whl",
            "faa9f6063d8cdcbbf2d30d00f41ec951b34e36c4459c2f9385646054ce1b4ff9",
        ),
        (
            "rapids_logger",
            f"{_PYPI_FILES}/bf/0e/093fe9791b6b11f7d6d36b604d285b0018512cbdb6b1ce67a128795b7543/"
            "rapids_logger-0.1.19-py3-none-manylinux_2_27_x86_64.manylinux_2_28_x86_64.whl",
            "6797beb4a0d6874658944ddc38a1245059cd30ac6304f1e1f2b7d8c23db7dd18",
        ),
    ],
    "armv8": [
        (
            "libcudf",
            f"{_NVIDIA_INDEX}/libcudf-cu12/libcudf_cu12-25.6.0-py3-none-manylinux_2_28_aarch64.whl",
            "68825313c584101ce9d3155c8ca6c4219e3083b3efb4d2991dc03f1034063b2e",
        ),
        (
            "librmm",
            f"{_NVIDIA_INDEX}/librmm-cu12/librmm_cu12-25.6.0-py3-none-manylinux_2_24_aarch64.manylinux_2_28_aarch64.whl",
            "000a58c472853c706a36e2ad25fa0588b2710090611757f0e9ab3b65c45c2527",
        ),
        (
            "libkvikio",
            f"{_NVIDIA_INDEX}/libkvikio-cu12/libkvikio_cu12-25.6.0-py3-none-manylinux_2_28_aarch64.whl",
            "442c4216cae268488b35f701124fdc15b989d76711a9808d88d7ef5ff569bb6f",
        ),
        (
            "rapids_logger",
            f"{_PYPI_FILES}/0e/b9/5b4158deb206019427867e1ee1729fda85268bdecd9ec116cc611ee75345/"
            "rapids_logger-0.1.19-py3-none-manylinux_2_26_aarch64.manylinux_2_28_aarch64.whl",
            "27be79b29d4545aef9b7f4608c258b5acfe984081a8bdf72381948c0dfccf14f",
        ),
    ],
}


class CudfConan(ConanFile):
    name = "cudf"
    description = "GPU DataFrame library (prebuilt RAPIDS libcudf wheels, CUDA 12)"
    license = "Apache-2.0"
    url = "https://github.com/rapidsai/velox-testing"
    homepage = "https://github.com/rapidsai/cudf"
    package_type = "shared-library"
    settings = "os", "arch"

    def validate(self):
        if self.settings.os != "Linux" or str(self.settings.arch) not in _WHEELS:
            raise ConanInvalidConfiguration(f"{self.ref} only provides Linux {'/'.join(_WHEELS)} binaries")
        if self.version != "25.06":
            raise ConanInvalidConfiguration(f"{self.ref}: only version 25.06 is pinned")

    def build(self):
        for name, url, sha256 in _WHEELS[str(self.settings.arch)]:
            get(self, url, sha256=sha256, destination=self.build_folder, filename=url.rsplit("/", 1)[1])

    def package(self):
        # The wheels share one layout (include/ and lib64/ with CMake configs under lib64/cmake and
        # lib64/rapids/cmake), so merging them keeps every config's relative paths valid. The
        # bundled zstd is left out: libcudf links it statically, and its headers would shadow the
        # consumer's zstd.
        zstd = ["zstd.h", "zdict.h", "zstd_errors.h", "libzstd.a", "cmake/zstd/*", "pkgconfig/*"]
        for name, _, _ in _WHEELS[str(self.settings.arch)]:
            src = os.path.join(self.build_folder, name)
            copy(self, "*", os.path.join(src, "include"), os.path.join(self.package_folder, "include"), excludes=zstd)
            copy(self, "*", os.path.join(src, "lib64"), os.path.join(self.package_folder, "lib64"), excludes=zstd)
            copy(
                self,
                f"{name}*.dist-info/*LICENSE*",
                self.build_folder,
                os.path.join(self.package_folder, "licenses", name),
                keep_path=False,
            )

    def package_info(self):
        # CMake consumers use the configs shipped in the wheels; CMakeDeps must not generate its own.
        self.cpp_info.set_property("cmake_find_mode", "none")
        cudf = self.cpp_info.components["cudf"]
        # With components, Conan reads builddirs (added to CMAKE_PREFIX_PATH) from them only.
        cudf.builddirs = ["lib64/cmake", "lib64/rapids/cmake"]
        cudf.libs = ["cudf", "rmm", "kvikio", "rapids_logger"]
        cudf.libdirs = ["lib64"]
        cudf.includedirs = ["include", "include/rapids"]
        cudf.system_libs = ["dl", "pthread"]
        cudf.defines = ["LIBCUDACXX_ENABLE_EXPERIMENTAL_MEMORY_RESOURCE"]
        self.runenv_info.prepend_path("LD_LIBRARY_PATH", os.path.join(self.package_folder, "lib64"))

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

import foundationsPlugin from '@nvidia/foundations-tailwind-plugin'

const foundations = foundationsPlugin({ 'log-level': 'silent' })

export default {
    ...foundations,
    handler: function handler(api) {
        foundations.handler({
            ...api,
            addBase: function addBase(styles) {
                const fontFaces = styles['@font-face']
                if (!fontFaces) {
                    api.addBase(styles)
                    return
                }

                // Elements fonts are bundled locally. Keep the plugin's local
                // fallbacks without introducing external font downloads.
                api.addBase({
                    ...styles,
                    '@font-face': fontFaces.filter(
                        function localFontFace(face) {
                            return !face.src.includes('url(')
                        }
                    ),
                })
            },
        })
    },
}

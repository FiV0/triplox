import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import rehypeKatex from 'rehype-katex';
import remarkMath from 'remark-math';
import starlightBlog from 'starlight-blog';
import starlightLlmsTxt from 'starlight-llms-txt';
import starlightThemeBlack from 'starlight-theme-black';

export default defineConfig({
  site: 'https://triplox.xyz',
  vite: {
    plugins: [
      {
        // Fix the missing comma in starlight-theme-black 0.6.0 base.css that breaks Vite 8 lightningcss minification.
        name: 'fix-starlight-theme-black-css',
        transform(code, id) {
          if (id.includes('starlight-theme-black') && id.split('?')[0].endsWith('base.css')) {
            return code.replace(':after :before', ':after, :before');
          }
        },
      },
    ],
  },
  redirects: {
    '/apis/overview': '/clients/overview',
    '/apis/clojure': '/clients/clojure',
    '/apis/rust': '/clients/rust',
    '/apis/java': '/clients/java',
  },
  markdown: {
    remarkPlugins: [remarkMath],
    rehypePlugins: [rehypeKatex],
  },
  integrations: [
    starlight({
      title: 'Triplox',
      // Pin a monospace stack whose fonts all ship box-drawing glyphs so the
      // ASCII architecture diagrams stay aligned on mobile (no per-glyph
      // fallback to a different-width font). See src/styles/colors.css.
      expressiveCode: {
        styleOverrides: {
          codeFontFamily:
            "'DejaVu Sans Mono', Menlo, Consolas, 'Liberation Mono', 'Courier New', monospace",
        },
      },
      logo: {
        light: './src/assets/logo_light.svg',
        dark: './src/assets/logo_dark.svg',
        replacesTitle: false,
      },
      customCss: [
        '@fontsource-variable/geist',
        './src/styles/colors.css',
        'katex/dist/katex.min.css',
      ],
      components: {
        Sidebar: './src/components/Sidebar.astro',
        PageTitle: './src/components/PageTitle.astro',
        ThemeProvider: './src/components/ThemeProvider.astro',
      },
      social: [
        {
          icon: 'github',
          label: 'GitHub',
          href: 'https://github.com/FiV0/triplox/',
        },
        {
          icon: 'discord',
          label: 'Discord',
          href: 'https://discord.gg/JSaGCaVre',
        },
      ],
      plugins: [
        starlightThemeBlack({
          navLinks: [
            { label: 'Docs', link: '/getting-started/introduction/' },
            { label: 'Blog', link: '/blog/' },
          ],
          footerText: '',
        }),
        starlightBlog({ navigation: 'none' }),
        starlightLlmsTxt(),
      ],
      sidebar: [
        {
          label: 'Getting Started',
          items: [
            { label: 'Introduction', slug: 'getting-started/introduction' },
            { label: 'Quick Start', slug: 'getting-started/quick-start' },
            { label: 'Architecture', slug: 'getting-started/architecture' },
            { label: 'Concepts', slug: 'getting-started/concepts' },
          ],
        },
        {
          label: 'Data Model',
          collapsed: true,
          items: [
            { label: 'Overview', slug: 'data-model/overview' },
          ],
        },
        {
          label: 'Transactions',
          collapsed: true,
          items: [
            { label: 'Life of a transaction', slug: 'transactions/life-of-a-transaction' },
            { label: 'Transaction Data', slug: 'transactions/transaction-data' },
            { label: 'Schema', slug: 'transactions/schema' },
            { label: 'Transaction Model', slug: 'transactions/transaction-model' },
            { label: 'Partitions', slug: 'transactions/partitions' },
          ],
        },
        {
          label: 'Query Language',
          collapsed: true,
          items: [
            { label: 'Datalog', slug: 'query-language/datalog' },
            { label: 'Expression Engine', slug: 'query-language/expression-engine' },
          ],
        },
        {
          label: 'Incremental Queries',
          collapsed: true,
          items: [
            { label: 'Overview', slug: 'incremental-queries/overview' },
            { label: 'Tutorial', slug: 'incremental-queries/tutorial' },
          ],
        },
        {
          label: 'Operations',
          collapsed: true,
          items: [
            { label: 'Overview', slug: 'operations/overview' },
          ],
        },
        {
          label: 'Clients',
          collapsed: true,
          items: [
            { label: 'Overview', slug: 'clients/overview' },
            { label: 'Clojure', slug: 'clients/clojure' },
            { label: 'Rust', slug: 'clients/rust' },
            { label: 'Java', slug: 'clients/java' },
          ],
        },
        {
          label: 'Roadmap',
          collapsed: true,
          items: [
            { label: 'Roadmap', slug: 'roadmap/roadmap' },
            { label: 'Open questions', slug: 'roadmap/open-questions' },
          ],
        },
      ],
    }),
  ],
});

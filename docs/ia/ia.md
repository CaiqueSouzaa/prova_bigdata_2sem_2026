## 1. Ferramenta utilizada e método de trabalho

O trabalho contou com o apoio de um **assistente baseado em LLM**, usado como
**tutor e consultor técnico**: tirar dúvidas, explicar conceitos, sugerir
abordagens e revisar decisões. **Todo o código, a infraestrutura e a
documentação foram escritos pelo autor**, que também executou e validou cada
entrega.

---

## 2. Interações com a IA e validação de cada entrega

### Sessão 1 — Planejamento e arquitetura (08/12/2026)

> **[16:12]** O enunciado pede um planejamento com 7 seções
> obrigatórias. Como posso organizar esse documento para que fique claro e
> fácil de avaliar?
>
> **IA:** Uma boa prática é seguir a mesma ordem das seções do enunciado, usando
> um título para cada uma, para que o avaliador encontre tudo rapidamente. Em
> cada seção, apoie as afirmações em números reais dos seus dados, em vez de
> estimativas.
>
> **[16:31]** E para o diagrama de arquitetura, qual formato você
> recomenda?
>
> **IA:** Um formato vetorial como SVG é bom para editar e mantém a qualidade em
> qualquer tamanho. Vale exportar também um PNG, porque ele abre em qualquer
> visualizador e no próprio repositório.
>
> **[16:54]** Escrevi o `docs/planejamento.md` e desenhei o
> `docs/img/arquitetura.svg`, exportando também o `.png`. Conferi as 7 seções e
> chequei os números diretamente em `data/amostra/`.
>
> **[17:01]** Revisando o arquivo, notei títulos com níveis
> inconsistentes e alguns erros de digitação. Tem alguma forma prática de
> revisar isso?
>
> **IA:** Confira se a hierarquia de títulos segue uma ordem lógica (`#`, `##`,
> `###`, sem pular níveis) e se listas e tabelas usam o mesmo padrão em todo o
> documento. Para os erros de texto, uma releitura em voz alta ou um corretor
> ortográfico ajudam a encontrar o que passa despercebido.
>
> **[17:03]** Corrigi a formatação e os erros de texto.

**Validação (pelo autor):** conferência das 7 seções obrigatórias, inspeção
visual do diagrama PNG e checagem dos números contra `data/amostra/`.

**Commits:** (17:00:28) — planejamento e diagrama;
(17:03:57) — correções de formatação e texto.

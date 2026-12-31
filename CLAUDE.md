# Matrix — contexto de projeto

Resumo operacional para o Claude Code. A especificação funcional completa do módulo Saldos (regras de negócio, mockups, decisões) está em `docs/spec_saldos_matrix.md`.

## O que é

Matrix é um sistema de análise de dados para uma rede de postos de combustível, multi-tenant (`cod_empresa`). Módulos: Financeiro, Operações, Vendas, Logística, Suprimentos, Indústria, RH, Vistorias, Performances, Treinamentos, Compliance, Configurações, Usuários, Canivete Suíço e Projetos.

- Empresas: `EMP010` (Lucena), `EMP011` (Vilela), `EMP011ADM`, `EMP011CONV` (Vilela Conveniência), `EMP012` (30 Set CZ), `EMP015` (MUB)
- **MUB — EMP015** (08/12/2026, `migrations/criar_empresa_emp015_mub.sql`, idempotente): Moda Util Brasil, confecção que usa o TOTVS Moda. **Lojas de venda ao público numeradas a partir da filial 11** (loja 1 = 11, loja 2 = 12…; 1 a 10 ficam para a indústria): 11 = Loja São José (CNPJ 0002-53), 12 = Loja CCAB Sul (CNPJ 0003-34, "Loja Petrópolis" no banco), 13 = Outlet Ponta Negra (CNPJ próprio, Terras Potiguares — tratado como filial, como a Utitextil) (`migrations/adicionar_lojas_emp015.sql`). Filial 1 = Fábrica; filial 2 = **Utitextil** (`migrations/adicionar_filial_utitextil_emp015.sql`) — o que a Fábrica repassa a ela é transferência entre filiais (conta 7/3, nomeada "Transferencias Entre Filiais"), não despesa, embora o TOTVS lance como pagamento de títulos. Na MUB transferência entre empresas e entre filiais são a mesma coisa (decisão do cliente): tudo vai para a 7/3, a 7/2 não se usa. Os grupos gerenciais (1–7) são globais, sem `cod_empresa`; as 105 contas gerenciais foram copiadas da **EMP013 (O Closet)**, o plano mais próximo de moda — as descrições se ajustam na tela de Contas Gerenciais. Usuárias (18/12/2026, `migrations/criar_usuarias_mub.sql`): Mariana (90), Yasmin (91), Raissa (92), Silvana (93), senha `'!'` até o Astênio definir; as quatro consultam Moda e Fluxo de Caixa, e a Mariana tem também tudo o que a Ellen tem na EMP012, com Caixas e Saldos (consultar e alterar) na **Area I** (id 8, todas as filiais — `migrations/area_e_acessos_mariana_mub.sql`). Contas bancárias de Saldos tiradas dos extratos (`migrations/contas_bancarias_emp015_mub.sql`): BB, Itaú, Santander e Bradesco, cada um com a sua linha de aplicação.
- **Empresas arquivadas** (`empresas.arquivada` / `arquivada_em`, `migrations/arquivar_empresas.sql`, 11/11/2026): saem do seletor de empresas e dos atalhos do topo e **não abrem nem para o superusuário**, mas nenhum dado é apagado. Arquivar/desarquivar é **só pelo banco** (pedido ao Claude: `UPDATE empresas SET arquivada = true, arquivada_em = now() ...`), não há tela. O superusuário vê a lista em **Escolher empresa → 🗄 Empresas arquivadas** (`/empresas_arquivadas`). O login filtra as arquivadas (`auth_routes.py`); sessão aberta antes do arquivamento é podada no `before_request` `_barrar_empresa_arquivada` (`app.py`), que devolve ao seletor quem estava dentro — a lista vem de `codigos_arquivados()` (`services/empresas_service.py`), em cache de 60 s por processo, então desarquivar leva até 1 minuto para valer. Código de arquivada não se reaproveita: a linha fica em `empresas` e `uq_empresas_cod_empresa` + `uq_empresas_cod_empresa_normalizado` (`upper(btrim(...))`) recusam o repetido. Arquivadas hoje: EMP011, EMP011ADM, EMP011CONV, EMP012ADM (30 Set CZ Administração, 08/12/2026), EMP013 (O Closet), EMP014 (30 Setembro AL).
- **Dados da Vilela apagados (19/11/2026)**: tudo das EMP011, EMP011ADM e EMP011CONV saiu do banco (96.344 linhas em 65 tabelas, mais os usuários Erica, Rayonara e Lidiane, que só tinham a Vilela). Só ficaram as 3 linhas arquivadas em `empresas`, para os códigos não serem reaproveitados. Antes foi feito backup do schema `public` em `~/Backups/matrx/matrx_public_20261119_0829.dump` (pg_dump -Fc; restaurar com `pg_restore` do `libpq` do Homebrew). A movimentação 261 da EMP012 apontava para o cargo Frentista da EMP011 e foi trocada pelo Frentista da EMP012 (id 15).
- Banco: PostgreSQL via Supabase
- Autenticação: **custom**, não é Supabase Auth — tabela própria `usuarios` com `senha_hash`. Não existe `auth.uid()`.
- **Alterar minha senha** (07/12/2026, `GET/POST /minha_senha` em `routes/auth_routes.py`, `templates/minha_senha.html`): clicar no próprio nome (👤) no topo. Qualquer usuário logado, sem permissão; pede a senha atual, nova + confirmação, mínimo 6 caracteres, sem espaço nas pontas. Existe porque a tela de Usuários só lista quem tem vínculo em `usuarios_empresas` com a empresa aberta — o superusuário não aparece lá, e a senha dele só mudava direto no banco.
- **Usuários de IA** (07/12/2026, `migrations/criar_usuarios_ia.sql`, re-executável): Muse (86), ChatGPT (87) e Claude (88), e-mails `<nome>@inovai.com.br`, usuários comuns com **todas** as opções do catálogo, todas as filiais e áreas de Saldos na EMP010 e na EMP012 (as IAs também lançam, decisão do Astênio). Perfil `operador`, não `admin` — não administram usuários. A senha não está na migration: nasce `'!'` (login recusado) e é o Astênio quem a define. Permissão criada depois não chega sozinha: rodar a migration de novo. Ainda não há expiração de acesso.
- Controle de acesso: `usuarios_empresas` (empresa) + `usuarios_filiais` (filial) + `usuarios_permissoes` (ação/tela, ligada a `permissoes_catalogo`) — checado na API, não em RLS por linha. Superusuário faz bypass em tudo.
- **Trava do Financeiro** (18/12/2026, `services/trava_financeiro_service.py`, `before_request` dos blueprints `financeiro` e `importacoes`): várias telas só escondiam o botão e abriam pelo endereço para qualquer usuário logado — Exclusões, Importações, Lançamentos, Contas Gerenciais, CR. `PERMISSOES_POR_ENDPOINT` diz a opção que cada endpoint exige (a mesma do menu; basta uma da lista) e `importacoes.*` exige `IMPORTACOES`. Tela volta ao Escolha o sistema com aviso (que passou a mostrar flash); chamada de JavaScript recebe 403 em JSON. **Rota nova do Financeiro entra nessa lista ou usa `@permissao_obrigatoria`.** Ainda abertas, fora do Financeiro: `/configuracoes/*` (filiais, áreas, inclusive excluir), `/treinamentos/<id>/...`, `/vendas/cadastros/filiais` e partes do Canivete.
- RLS nas tabelas novas: só para bloquear acesso direto via chave anônima; a API usa a **service role key**.

## Convenções do schema (seguir sempre)

- PK: `id_<entidade>` inteiro, `GENERATED BY DEFAULT AS IDENTITY`
- Toda tabela carrega `cod_empresa character varying`
- Filial é referenciada por `(cod_empresa, cod_filial)` — **nunca** por um `filiais.id` interno
- Área é referenciada por `id_area integer` (FK para `areas.id_area`)
- Status/tipo: `character varying` livre, não enum do Postgres
- Auditoria: `criado_em` / `atualizado_em` (`timestamp without time zone`, default `now()`)
- `ordem integer default 10`
- Nada de subtotal/total/diferença/variação como coluna — sempre calculado na consulta, nunca persistido
- **Toda tabela nova nasce com `ALTER TABLE public.<tabela> ENABLE ROW LEVEL SECURITY;` na própria migration** — sem policy nenhuma. A aplicação usa a service role key, que faz bypass; a chave anônima é pública (vai no front) e sem RLS qualquer um lê/edita/apaga a tabela pela API REST do Supabase. Esquecer isso dispara o alerta `rls_disabled_in_public` do Security Advisor — foi o que aconteceu com as 6 tabelas da Agenda/Projetos, corrigido em `migrations/habilitar_rls_agenda_projetos.sql` (12/08/2026). Para conferir o estado: `select relname, relrowsecurity from pg_class c join pg_namespace n on n.oid = c.relnamespace where n.nspname = 'public' and c.relkind = 'r' and not c.relrowsecurity;`
- Views em `public` sempre com `security_invoker = true` (é o caso da única existente, `totais_por_dia`) — view `SECURITY DEFINER` fura o RLS das tabelas de baixo

## Infra

- **Conexão por requisição** (`db.py`): abrir conexão com o banco remoto custa ~600 ms, muito mais que as consultas. `get_connection()` devolve a **mesma** conexão para todos os chamadores dentro de uma requisição Flask e ignora `close()` (as ~210 chamadas espalhadas fazem `finally: conn.close()`). Quem fecha de verdade é o teardown em `app.py`. Fora de requisição (scripts, cron) abre uma nova.
- **Gravação em lote grande = `copiar_linhas` (COPY), não `execute_values`** (`db.py`, 08/10/2026). O `INSERT ... VALUES` de milhares de linhas fica no `pg_stat_statements` como texto com um `$n` por campo (lote de 5.000 linhas = 414 KB, e cada tamanho de lote vira entrada nova). A importação de vendas acumulou 19 MB ali, e o `postgres_exporter` do Supabase, que lê essa tabela a cada ~10 s, derramava ~24 MB em arquivo temporário por leitura — ~100 GB/dia, o alerta de **Disk IO Budget**. Corrigido em `vendas_diarias` (as duas importações) e `mercado_anp_postos`, com `pg_stat_statements_reset()`. Para conferir: `select temp_files, pg_size_pretty(temp_bytes) from pg_stat_database where datname = current_database()` em dois momentos — com o sistema parado não deve crescer. `execute_values` pequeno (dezenas de linhas) não é problema.
- **Ícones de atalho no topo** (`app.py`, context processor `_injetar_atalhos_topo`): roda em TODA página que estende `base.html`. As permissões saem de **uma consulta só** e ficam em cache na sessão, amarradas a `(id_usuario, cod_empresa)`. Ao acrescentar um ícone novo, incluir a opção na mesma consulta — não criar outra.
- **Atalhos de módulo na barra de navegação** (20/11/2026, `templates/components/nav.html`): depois da casinha e do Voltar, a **sigla de 3 letras** (`sigla`: OPE, FIN, VEN, LOG…) de cada módulo que o usuário pode abrir (permissão `<SISTEMA>/MENU`; PDV também exige `empresa_opera_pdv`), em cinza discreto como os chips de empresa do topo — a primeira versão, com emoji e filete colorido, ficou espalhafatosa; o módulo atual fica cinza-escuro (decidido por `request.blueprint`). A lista é única, `MODULOS_SISTEMA` em `services/modulos_service.py` — **módulo novo no menu principal entra aí também**. Uma consulta só, guardada na sessão (`_modulos_topo`, amarrada a usuário + empresa) e renovada a cada abertura de Escolha o sistema. Não aparece no primeiro nível (a tela de escolha não inclui `nav.html`), nem quando o usuário tem um módulo só.
- **Log de uso** (21/12/2026, `log_uso`, `migrations/criar_log_uso.sql`, `services/log_uso_service.py`, consulta em `routes/log_uso_routes.py` + `templates/log_uso.html`): por empresa, uma linha por **login** (`LOGIN`; quem tem várias empresas é registrado na que escolher), **troca de empresa** (`EMPRESA`), **tela aberta** (`TELA`, GET que devolve HTML; título lido da `pagina-titulo`/h1/h2) e **ação** (`ACAO`, POST/PUT/PATCH/DELETE com status < 400: "Gravou"/"Excluiu"/"Importou" + nome da rota + parâmetros de "onde" — filial, data, id… —, nunca senha). A ação fica no `endpoint` da **tela de onde veio** (pelo Referer), para o "L" da tela mostrar também as gravações por API. **Gravação automática vira uma linha por usuário × rota a cada 5 min**; exclusão e importação nunca se juntam; a mesma tela reaberta em 10 s não repete. Estimativa: ~3 mil linhas por dia útil, ~125 MB em 6 meses (~2% dos 8 GB do plano Pro). **Como grava**: `after_request` só monta a linha em memória; o teardown `gravar_pendentes` (registrado depois do que fecha a conexão, e o Flask roda os teardowns em ordem inversa) faz `rollback` — o mesmo que o teardown faria — e grava por `copiar_linhas` na **conexão que a requisição já abriu**; sem conexão aberta, a linha espera na fila em memória (até 500) pela próxima requisição. Comando de texto fixo: não incha o `pg_stat_statements`. Falha no log nunca derruba a tela. **Expurgo de 6 meses** sem rotina: a primeira gravação do dia, por processo, apaga o que passou do prazo (índice em `criado_em`), e a consulta só lê 6 meses. **"L"**: botão discreto no canto inferior esquerdo de toda página do `base.html`, abre `/log-uso/?ep=<endpoint>` (data com as setas, 1/7/30 dias, tipo e usuário; ✕ tira o filtro de tela). No log, o **← Voltar** e um **✕** discreto no lugar do "L" voltam à tela de origem, com os filtros dela (`_origem`: Referer do clique, depois `de` na URL, mantido por todo filtro e link do log; sem origem, menu principal). Só superusuário por enquanto; a permissão `CONFIGURACOES/LOG_USO` (ordem 150) existe e não foi concedida — entra na mesma consulta do `_injetar_atalhos_topo` (`pode_ver_log`). Horários gravados em UTC, mostrados em Recife (−3 h).

## Convenções de tela

- **Nada de `confirm()` / `alert()` do navegador.** O diálogo nativo mostra o endereço do servidor no cabeçalho e ignora a identidade visual. Toda confirmação passa pelo modal global do `base.html`:
  - em código assíncrono: `if (!await confirmarGlobal("Excluir este registro?")) return;`
  - em formulário/botão: `onsubmit="return confirmarEnvio(this, 'Excluir este feriado?')"` — barra o envio, pergunta e refaz a ação no "Confirmar" (usa `elemento.click()` nos botões, para não perder `formaction`)
  - com título próprio ou HTML na mensagem: `mostrarConfirmacaoGlobal(titulo, mensagem, aoConfirmar, aoCancelar)`

  Fechar o modal **é cancelar**: `fecharConfirmacaoGlobal()` dispara o callback de cancelamento, senão a `Promise` de `confirmarGlobal` ficaria pendente para sempre. Os 37 `confirm()` espalhados pelos templates foram convertidos em 01/09/2026.

- **Nada de grade com rolagem interna.** Tabela larga não fica dentro de uma caixa com `overflow-x: auto` (ou `overflow: auto`) que rola por dentro, presa entre margens: a caixa cresce com a tabela e **quem rola é a página**, como no matricial (decisão do cliente, 17/12/2026). Padrão: o painel com `display: inline-block; min-width: 100%; box-sizing: border-box` e a tabela com `min-width: 100%` (nunca `width: 100%` dentro de um painel inline-block, que dá medida circular). Corrigido em Logística (Acompanhar/Pagar e Montar Carregamentos, Carretas, Lançar e Consultar Despesas, a composição do carregamento); outras telas antigas ainda podem ter, e se corrigem quando forem mexidas.

- **Imagem nunca é gravada na resolução em que chegou** (decisão do cliente, 17/12/2026): toda foto, upload ou colagem passa por `services/imagem.py` (`preparar_foto_reduzida` ou `reduzir_imagem_colada`) — PDF por `services/pdf_reducao.py` — antes de ir para o Storage.

- **Navegabilidade entre datas: todo seletor de data tem as setas verdes ← →** (padrão do sistema, decisão do cliente, 17/12/2026 — não precisa ser pedido). Mesmas setas do matricial (`.btn-mes-nav`: 38×38 px, fundo `#c8e6c9`, hover `#a5d6a7`, ← e → em negrito): **← antes** do primeiro seletor e **→ depois** do último. Mês/ano: andam mês a mês e o ano acompanha na virada; com mês "Todos", ano a ano; só ano: ano a ano; data única: dia a dia (ou dia útil, quando a tela só trata dias úteis). As setas **mantêm os demais filtros** da tela e a lista de anos do `<select>` inclui o ano a que a seta chegou. Toda tela nova com data já nasce com elas; tela antiga sem setas ganha quando for mexida.

## Como testar sem navegador

Não há suíte automatizada. O que funciona bem:

- **Requisição autenticada**: gerar cookie de sessão assinado e usar `curl`.
  ```python
  from flask.sessions import SecureCookieSessionInterface
  import app as m
  s = SecureCookieSessionInterface().get_signing_serializer(m.app)
  print(s.dumps({'id_usuario':2,'tipo_global':'superusuario','cod_empresa':'EMP010','nome_empresa':'X','nome_usuario':'Y'}))
  ```
  Usar `curl -L` quando a rota puder redirecionar por falta de permissão — sem isso o cabeçalho nem chega a ser renderizado e o teste engana.
- **Lógica de JavaScript**: extrair as funções do HTML servido e rodar em JavaScriptCore (`osascript -l JavaScript`), com stubs de `document`/input. Foi assim que os bugs de digitação da tela de Saldos foram reproduzidos e comprovados.
- O servidor de desenvolvimento roda em `localhost:5001` em modo debug (recarrega sozinho a cada alteração).

---

# Módulo Financeiro

## Saldos (conciliação diária banco × sistema)

Primeiro item do menu do Financeiro. Tabelas em `migrations/criar_tabelas_saldos.sql`: `contas_bancarias`, `indicadores_recebiveis`, `competencia_mes`, `saldos_bancarios`, `saldos_recebiveis`, `valores_informados`.

- `contas_bancarias` e `indicadores_recebiveis` são cadastros **por empresa**, não por área — todas compartilham o mesmo conjunto; filial que não usa lança zero.
- Os saldos referenciam o cadastro por FK, **não** valores fixos em código — o cadastro define as linhas da tela.
- Variação dia a dia vale para qualquer conta/indicador cadastrado, nunca lista fixa. Calculada **em Python** (não `LAG`) — ver bug abaixo.

**Permissões** (`permissoes_catalogo`, sistema `FINANCEIRO`): `MENU_SALDOS` 505, `CONSULTA_SALDOS` 506, `LANCAMENTO_SALDOS` 507, `CADASTRO_CONTAS_BANCARIAS` 508.

**Endpoints** (`routes/financeiro_routes.py`, seção "SALDOS"): CRUD de `contas-bancarias`, `indicadores-recebiveis`, `competencias`; `GET /api/saldos`; 3 upserts em lote (`PUT /api/saldos/bancarios`, `/recebiveis`, `/valores-informados`); `GET/POST /api/usuarios-areas-saldos` + `DELETE /<id>`; `GET/POST /api/saldos/liberacao-temporaria`.

**Telas**:
- `templates/saldos.html` — seletor de área (só as liberadas), chips de período, setas ← → que deslocam o par de datas em 1 dia, 3 modos (Bancos/Sistema/Lado a lado, cabeçalho azul/roxo), blocos por dia em grid estilo Excel (mesmo padrão de `matricial.html`: `table-layout: fixed`, colgroup fixo, primeira coluna congelada, mapa de calor). Variação e Valores Informados **só no modo Bancos**. No Lado a lado, divergência banco×sistema pinta as **duas** células de vermelho vivo. Botão "Duplicar de Anteontem" aparece só no card de ontem, e só quando o bloco de ontem está zerado e o de anteontem tem valor.
- `templates/configurar_saldos.html` — **menu** de configuração, em `Financeiro → Saldos → Configurar Saldos`. Uma página por opção: Períodos de Apuração (`saldos_periodos.html`), Feriados (`saldos_feriados.html`), Parâmetros de Visualização (`saldos_parametros_visualizacao.html`), Contas Bancárias (`saldos_contas_bancarias.html`), Indicadores de Recebíveis (`saldos_indicadores_recebiveis.html`), Liberação Temporária (`saldos_liberacao_temporaria.html`), todas sob `/saldos/configurar/...`. As três últimas ficavam em `Financeiro → Cadastros` (`cadastro_saldos.html`, removido); Acesso por Área virou item do próprio menu de Saldos (`acessos_area_saldos.html`). Períodos, Feriados e Parâmetros de Visualização exigem `CONFIGURAR_SALDOS`; as outras três, `CADASTRO_CONTAS_BANCARIAS` — o menu abre com **qualquer uma** das duas e só mostra o que o usuário pode.

**Auditar Saldos** (26/12/2026, `GET /saldos/auditar`, `auditar_saldos`, `templates/auditar_saldos.html`), botão ao lado de Informar Saldos: **uma linha por dia útil** com a bola verde (bate) ou vermelha (difere) na primeira coluna, saldo nos bancos, saldo no sistema e diferença. Só leitura. Mesmo acesso de Informar Saldos, sem permissão nova: `INFORMAR_SALDOS` + as áreas de `usuarios_areas_saldos`; área "Todas" soma só as áreas do usuário. Só contas bancárias ativas (em Estoques e Recebíveis o sistema é espelho do banco). Filtros (decisão do cliente, sem faixa de datas): área, ano e mês com as setas verdes, e situação (todas / com diferença / batendo / sem lançamento). Mostra sempre o mês inteiro; o corrente vai até ontem. No rodapé, o total das diferenças dos dias em tela. À direita, **Sistema × Fluxo de Caixa** (`services/auditoria_saldos_fluxo_service.py`): por filial, a variação do saldo do sistema desde o dia útil anterior contra a soma de `lancamentos_detalhamento` no intervalo (fim de semana e feriado entram no dia útil seguinte); a linha do dia abre as filiais. Sem comparação (bola cinza, com o motivo): sem saldo num dos dois dias, conta com banco e sem sistema, ou fluxo importado antes do dia útil seguinte (`criado_em`). O filtro Situação é só do Banco × Sistema. Dia sem valor nenhum = "Sem lançamento", bola cinza. A bola também fica vermelha quando o total fecha só porque contas se compensam, e a Observação diz isso; com "Todas", ela lista a área que não lançou no dia.

**Diferença banco × sistema** (28/12/2026), só nas contas bancárias e conta a conta (o que se compensa também conta), mesmo critério em Informar Saldos e em Auditar:

- **Bolas em Informar Saldos**, nos três modos: na frente da data, verde (bate), vermelha (difere) ou cinza (sem lançamento); no cabeçalho, bola vermelha na frente de cada filial com diferença (`conferirContas` no JS, refeito a cada valor salvo).
- **Link na Diferença de Auditar Saldos**: abre embaixo do dia as filiais com diferença, conta a conta, com o total de cada filial. Dia em que o total fecha em zero por compensação também tem o link.
- **Vermelho = aberto** (28/12/2026, regra do cliente): fora do prazo normal, o dia fica aberto para edição na área **enquanto ela tiver diferença**, sem prazo, sem ninguém liberar e sem precisar abrir Auditar; bateu, fecha sozinho. Vale para qualquer data antiga, e para o dia inteiro da área (contas, recebíveis, valores informados e importações). Calculado na hora (`filiais_abertas_por_diferenca`, dentro de `erro_data_bloqueada`, e `diaAberto` no JS de `saldos.html`, mesmo critério da bola); nada gravado. Quem edita continua precisando de `LANCAMENTO_SALDOS` e da área com alteração. A liberação manual segue valendo para a empresa inteira. A primeira versão liberava por 4 h ao abrir Auditar (tabela `saldos_liberacao_areas`, hoje sem uso): vencia sem ninguém perceber, e a Carol ficou sem editar.

**Antecipação de Dividendos** (`antecipacao_dividendos`, permissão `ANTECIPACAO_DIVIDENDOS` 511): dinheiro retirado das contas, por filial e data, com uma **observação** que explica a saída. A observação faz parte da identidade da linha — `(cod_empresa, cod_filial, data, observacao)` —, então a mesma data repete com explicações diferentes. Em **Consultar Variações** o bloco abre **uma linha por observação** ("Aplicação CDB DI", "Bloqueio judicial - ITAÚ"…), fechando em `Total Antecipações`, que é o que entra no `Total com Dividendos` e, por ele, na Projeção. Linha zerada continua aparecendo: é o que denuncia a explicação que perdeu o valor. Lançamento sem observação vira `SEM_OBSERVACAO` e vai para o fim da lista. **Variações por Filial** abre o mesmo bloco, com as colunas dela (filial → subtotal de área → total): as duas telas leem a mesma consulta e fecham no mesmo total.

Duas telas, ambas com a permissão 511 e o mesmo filtro (componente `templates/components/filtro_antecipacao.html`: **mês/ano** com as setas verdes ← → do matricial, que viram o ano; **área**, só com mais de uma; **filial**, das áreas escolhidas; tudo na URL e recortado no servidor):

- **Informar** (`/saldos/antecipacao-dividendos`, `antecipacao_dividendos.html`): **um lançamento por vez**. "+ Informar Antecipação" abre uma linha com data, filial, valor e observação (opcional), gravada pelo botão Salvar (`POST .../salvar`); a lista do mês tem Editar/Excluir **pelo `id_antecipacao`** (`POST .../<id>/excluir`). Até 31/10/2026 era uma planilha que gravava a cada tecla, com a linha identificada por data + observação — editar a observação duplicava o registro. Valor zero e texto que não é número são recusados; repetir filial + data + observação (`uq_antecipacao_dividendos`) é recusado com a mensagem para editar o existente — não soma calado.
- **Consultar** (`/saldos/antecipacao-dividendos/consultar`, `consultar_antecipacao_dividendos.html`): a planilha, **só leitura** — linha = data + observação, colunas = filiais, subtotal por área, total geral.
- Registros com **valor zero ficam fora das duas** (`_lancamentos_antecipacao`): a planilha antiga gravava zero em toda filial em branco da linha. Os 157 que existiam (de 188, todos da EMP010) foram apagados em 31/10/2026 (`migrations/apagar_antecipacao_dividendos_zeradas.sql`), sem mudar a soma (R$ 5.415.709,82); sobraram 31 lançamentos.

**Acesso por área**: tabela `usuarios_areas_saldos`. **Só o acesso à área basta** — não depende de `usuarios_filiais`. Quem tem a área vê/lança em todas as filiais dela. Gerenciado atrás de `CADASTRO_CONTAS_BANCARIAS` (decisão do cliente, não é exclusivo de superusuário). Funções-chave: `areas_permitidas_usuario()`, `filiais_permitidas_usuario()`, `cod_filiais_permitidas_lancamento()`.

**Só dias úteis**: a tela não gera sábado, domingo nem feriado. A variação encosta cada dia útil no **dia útil anterior** (sexta ← segunda; feriado no meio é pulado). Feriados ficam em `saldos_feriados` (`migrations/criar_tabela_saldos_feriados.sql`), cadastrados em **Saldos → Configurar Saldos → Feriados** (`templates/saldos_feriados.html`) (`GET /api/saldos/feriados` liberado para `CONSULTA_SALDOS`; POST/DELETE exigem `CONFIGURAR_SALDOS`). Helpers no backend: `carregar_feriados`, `eh_dia_util`, `dia_util_anterior`; no JS de `saldos.html`: `ehDiaUtil`, `diaUtilAtras`, `deslocarDiasUteis` (chips e setas ← → andam em dias úteis). O título de cada bloco mostra `04/08/2026 - Terça-feira`. A consulta busca só as datas necessárias (`data = ANY(...)`), incluindo o dia útil anterior que pode cair fora do período. **Consultar Variações e Variações por Filial** também: `_coletar_variacoes` só aceita dia útil como ponta do comparativo (existem lançamentos em sábados/domingos no histórico — sem esse filtro uma ponta cairia neles).

**Parâmetros de visualização por empresa**: `saldos_configuracoes` (`migrations/criar_tabela_saldos_configuracoes.sql`), uma linha por empresa, uma coluna `mostrar_*` por bloco de `saldos.html` — `mostrar_recebiveis` (Estoques e Recebíveis; junto com ele some a linha de TOTAL, que soma os dois blocos), `mostrar_variacoes`, `mostrar_valores_informados`. Todos ligados na EMP010, desligados nas demais; empresa sem linha = tudo desligado. Desmarcar só esconde — nada é apagado. A lista de colunas fica em `OPCOES_VISUALIZACAO_SALDOS`; ao acrescentar uma opção, incluir aí (leitura, gravação e SQL são montados a partir dela) e tratar a constante correspondente no JS. Lido por `config_saldos_empresa()` e gravado em `PUT /api/saldos/configuracoes`, que **grava a linha inteira** — a tela manda sempre o estado de todos os checkboxes (ambos `CONFIGURAR_SALDOS`).

**Trava de datas**: só dá para lançar/editar hoje e os **três últimos dias úteis** (`DIAS_UTEIS_EDICAO_SALDOS`; eram dois até 28/12/2026; numa segunda-feira, sexta, quinta e quarta — antes eram dias corridos, o que numa segunda liberava sábado e domingo, dias que a tela nem gera mais). Um usuário com `CADASTRO_CONTAS_BANCARIAS` pode liberar temporariamente uma data mais antiga na aba "Liberação Temporária"; a liberação **expira sozinha em 1 hora**, checada por horário (`saldos_liberacao_temporaria.ativado_em`), sem rotina em background. A trava real está nos 3 endpoints de lançamento (403), não só na tela.

**Importar valores de estoque (Operações → Saldos)**: as linhas de recebíveis marcadas com `indicadores_recebiveis.origem_estoque` (`COMPRA`, `TRANSITO`, `ESTOQUE` — na EMP010, "Compra Combustível", "Em Trânsito" e "Estoque") ganham um botão **Importar** na coluna TOTAL, só no modo Bancos e em dia editável. Ele puxa os mesmos números da **Consulta de Estoques** (`compras_rs`, `transito_rs`, `estoque_atual_rs`, lendo o relatório de estoques do **dia seguinte** ao saldo — o saldo do dia 10 fecha com a tela de estoques do dia 11, que traz a medição da manhã do 11 e as compras/trânsito do próprio dia 10), por filial da área. Condições: **tudo** precisa estar bloqueado em Operações **até** a data (não só ela — um dia aberto lá atrás ainda muda compras e trânsito; a varredura é `datas_bloqueio_pendentes`, que para nos 10 dias do bloqueio automático em vez de percorrer o histórico) e a linha precisa estar **zerada** (não sobrescreve digitação). **Estoque e Perdas/Sobras exigem ainda a medição do dia seguinte em todo tanque dos postos da área** (`tanques_sem_medicao`, em `services/estoques_service.py`): sem ela a Consulta de Estoques dá estoque zero, e a importação gravava esse zero calada — em 05/11/2026 a área II importou às 07:50 e 8 postos que mediram depois ficaram zerados. Agora recusa (409) listando os postos que faltam. Compra e Trânsito não dependem da medição e não passam por essa trava. **Posto que ainda não começou a operar não impede** (31/12/2026; Vista Serrana e Jericó tinham tanque cadastrado e travavam a área): sem nenhuma medição até a data e sem venda nem descarrego antes dela (`em_operacao`, `separar_sem_operacao`), entra com zero e a tela só avisa (⚠ no botão e mensagem depois de importar). Na primeira medição, venda ou carga, a trava passa a valer para ele sozinha. **Produto comprado por posto sem tanque dele** (carga que vai descarregar em outro: Santana → Paratibe, Pocinhos II → Boqueirão) entra em Compra e Trânsito desde 22/12/2026 (`compras_sem_tanque_rs`, somado em `totais_estoque_rs`); antes sumia, porque `linhas_estoque` parte dos tanques. A tela Consulta de Estoques continua sem mostrá-lo, então nesses casos Saldos fica maior que ela. Depois de importar, os campos ficam travados e o botão vira **Desfazer importação**, que zera a linha e libera de novo. Tabelas: `saldos_importacoes_estoque` (uma linha por empresa/data/área/indicador) e a coluna nova em `indicadores_recebiveis` (`migrations/criar_importacao_estoque_saldos.sql`). Endpoints `POST/DELETE /api/saldos/importar-estoque` (`LANCAMENTO_SALDOS`). A trava de edição de linha importada também vale em `PUT /api/saldos/recebiveis` (403), não só na tela.

**Carga histórica (Junho/26)**: `migrations/seed_saldos_junho26.sql`, gerado de duas planilhas reais (Área I - Thalyta, Área II - Carol). Rodar **depois** de `criar_tabelas_saldos.sql`. Faltam os dias **30 e 31/05/2026** (gap real; precisaria das planilhas originais para reprocessar).

**Prazo de digitação em Conferir Caixas**: hoje e os 4 dias corridos anteriores (`DIAS_EDICAO_CAIXA`; eram 3 até 28/12/2026).

**Conferência diária de Caixas e Saldos** (22/12/2026, `conferencia_diaria.py`, só leitura, EMP010): por área, compara caixa × WebPostos + lubrificantes, faltas, litragem, valores importados × origem, banco × sistema e empréstimos que não somam zero. Período: da segunda-feira até ontem (mínimo dois dias úteis, pulando feriado); o último dia útil fica de fora, porque ainda está sendo digitado. O Em Trânsito é refeito com os descarregos até o dia do saldo. Roda toda manhã, de segunda a sábado, por tarefa agendada no Claude Code do Astênio (`conferencia-caixas-saldos-lucena`). **Contra o fluxo de caixa** (`conferencia_fluxo.py`, `lancamentos_detalhamento`): despesas do caixa item a item (valor igual no dia, depois soma, outra data até 3 dias, outro posto), compra de combustível de Operações × conta 2.01.01, e despesas de Saldos × saídas do fluxo no total do período. O campo Despesas de Saldos segue o fluxo, não o caixa: inclui o abastecimento da frota (2.03.11), que o caixa não lança. Um dia só é conferido se o fluxo daquele posto foi importado no dia útil seguinte ou depois; senão avisa e pula.

### Bugs corrigidos em Saldos (não reintroduzir)

- **Variação zerada quando falta lançamento (2026-07-03)**: era `LAG()` sobre as linhas existentes — filial sem lançamento no dia era pulada, e a ausência virava `0.0`, escondendo variação real. Agora `montar_bloco_dia` recebe também as linhas do **dia anterior** e faz `hoje − ontem` em Python, com o mesmo default `0.0` dos dois lados.
- **Digitação instável nos valores**: o redesenho (após cada save e a cada 1,2 s) devolvia o foco por código, e o handler de `focus` reformatava o texto em digitação, injetando `,00` no meio (`66` → `66,00`; digitar a vírgula gerava `66,,00`). Somado a isso, `paraNumero` trocava só a **primeira** vírgula, então `66,,00` virava NaN e era **gravado como zero** silenciosamente. Corrigido com a flag `restaurandoFoco` (silencia o handler durante a restauração) e `paraNumero` tolerante a texto meio digitado. Como o valor errado era gravado como zero sem avisar, pode haver zeros espúrios de antes da correção.
- **Antecipação de Dividendos duplicando linhas (2026-09-01)**: a identidade da linha é `(empresa, filial, data, observação)`, e o campo de observação gravava a cada tecla (debounce de `input`) — cada prefixo digitado virava uma linha nova no banco, todas com o mesmo valor ("Baixa", "Baixa Fiado", "Baixa Fiado ore"…). O rename por `observacao_anterior` deveria evitar isso, mas com duas gravações em voo (debounce + `blur`) as duas liam o mesmo texto anterior e a segunda inseria em vez de renomear — foi essa corrida que também zerou uma linha vizinha. Agora: a observação **só grava ao sair do campo** (`obsParaGravar` devolve `_obsSalva` enquanto o campo está em foco, para que os valores digitados caiam na linha que já existe) e há **uma gravação de cada vez por linha** (fila em `tr._fila`). O DELETE devolve `removidos` — responder `ok` para uma linha inexistente fazia a linha sumir da tela e continuar no banco.
- **Fuso horário nas datas**: `formatarDataISO` usava `toISOString()` (UTC) — à noite o dia saía errado. Agora usa data local, com `parseDataISO` para o caminho inverso.

## CR Cartões — totalização por bandeira

O Excel "Movimentação de Cartões" traz a bandeira na coluna **Administradora** (col[1]). A importação existente (`cartoes_importar`) passou a gravar, na mesma transação, `cartoes_bandeiras` (filial × bandeira, `migrations/criar_cartoes_bandeiras.sql`) além de `cartoes_filiais` — a soma das duas fecha com `total_geral`. Guardado por filial para as telas filtrarem por área.

- `_nome_bandeira` tira acento e espaço duplo: o arquivo grafa "PERSONAL CARD COMBUSTÍVEL" e "COMBUSTIVEL" (viravam duas fatias). "GOLDI CARD" × "GOLDICARD" continuam separadas — não é acento, e juntar por palpite esconderia bandeira nova.
- **Posição por Bandeira** (`/cr/cartoes/bandeiras`, `CARTOES_BANDEIRAS` 1480): data + área, tabela com saldo, participação e variação contra a importação anterior, e pizza (Chart.js) com as 7 maiores + "Outras" (`BANDEIRAS_NO_GRAFICO`). O quadradinho da tabela repete a cor da fatia.
- **Variações por Bandeira** (`/cr/cartoes/bandeiras/variacoes`, `CARTOES_BANDEIRAS_VARIACOES` 1490): período + área + modo R$/%; gráfico de linhas (mesmas 7 + Outras) e grade data × bandeira com mapa de calor por coluna.
- Participação e variação são calculadas na consulta, nunca gravadas. As permissões foram concedidas a quem já tinha `CARTOES_CONSULTAR` / `CARTOES_VARIACOES`.
- **Vendas por Dia por Bandeira** (`/cr/cartoes/vendas-dia`, `CARTOES_VENDAS_DIA` 1495, `migrations/criar_cartoes_vendas_dia.sql`): **outra fonte** — não é o arquivo de Movimentação (que é saldo a receber), e sim o que os caixas lançaram em Conferir Caixas (`caixas_lancamentos`). Entram as formas com `caixas_formas_recebimento.eh_cartao`, checkbox "Cartão" em Conferir Caixas → Configurações, ao lado de "Fiado". Não se usa o `agrupamento` para decidir: na EMP010 o CHEQUE está em "CARTÃO FROTA" e na EMP012 nada tem agrupamento. **O grid do caixa não é a venda**: ele guarda a diferença, e o caixa lança na mesma célula vales, pagamentos e recebimentos (linhas negativas do detalhamento `caixas_lancamentos_detalhe`). Regra por célula (posto × dia × cartão), decidida com o cliente em 30/09/2026: cartão em `CARTOES_SOMA_GRID` (Personal Card, por trecho do nome) → o grid inteiro; sem detalhamento → o grid; com linha `ILIKE '%portal%'` → só as linhas PORTAL; com detalhamento e sem PORTAL → a soma das linhas **positivas** (a venda muitas vezes vem sem nome, "SITE", "BON II"…). Setembro/2026 EMP010: grid R$ 3.217.825,80 → venda R$ 3.501.134,00 (o Conexos, com 26 vales e nenhum PORTAL, é o que mais muda). Desenho de **Perdas e Sobras**: filtro mês/ano + área, uma linha por bandeira (a forma do caixa), **todos** os dias do mês nas colunas (1 ao 30/31, fim de semana sombreado) e o total. As linhas vêm em blocos pelo tipo (o `agrupamento`: DÉBITO, CRÉDITO, CARTÃO FROTA), com subtotal e TOTAL GERAL. Dentro do bloco, as bandeiras vêm da **maior para a menor** venda do mês, Dois mapas de calor **independentes**, cada um com a sua escala: nos dias, por linha (a bandeira contra ela mesma no mês); na coluna Total, por bloco (as bandeiras do mesmo grupo entre si — bloco de uma linha só fica sem cor). Não misturar as duas escalas. Bandeira sem venda no mês não vira linha. **O caixa não separa Master/Visa/Elo/Amex** — vêm somadas em DB REDE / CRD REDE (o detalhamento do caixa também não traz a bandeira); só os cartões frota casam um a um com a Posição por Bandeira. Nada gravado, e a permissão não foi concedida a ninguém.
- **Histórico**: o arquivo não é guardado, então importações antigas não têm bandeira. Só 24/09/2026 (EMP010) foi preenchida, a partir do mesmo arquivo. As datas antigas só entram reimportando — e a reimportação é barrada se Saldos já importou aquela data.

## CR Fiado — Recebimentos e Movimento por Dia

**Recebimentos por Dia** (`/cr/recebimentos`, `_parse_recebimentos_xlsx`) importa o relatório Notas/Duplicatas a Receber do WebPostos para `cr_recebimentos_dia`. Duas armadilhas do arquivo:

- A planilha declara a dimensão `A1:A1`, e em `read_only` o openpyxl lia **só a primeira célula**. Por isso o `ws.reset_dimensions()`.
- Duplicata que nasceu de NF-e tem documento `Nfe000000004781`; exigir só dígitos descartava R$ 80 mil calado. Conferência: a soma tem que fechar com os `Subtotais` do próprio relatório.

**Movimento do Fiado por Dia** (`/cr/movimento-fiado`, `FIADO_MOVIMENTO_DIA` 2120, `migrations/criar_cr_movimento_fiado_dia.sql`): posto ou geral, período, uma linha por dia com entradas × saídas × saldo e totais no rodapé. Nada gravado.

- **Entrada** = fiado novo dos caixas (`caixas_lancamentos`) nas formas marcadas com `caixas_formas_recebimento.eh_fiado` — checkbox "Fiado" em Conferir Caixas → Configurações. Só **NOTA / VALE da EMP010** está marcada; nas outras empresas é preciso decidir qual forma é fiado (CLIENTES? VALES?).
- **Saída** = `cr_recebimentos_dia`.

**Análise do fiado em Importar Fiado**: removida em 31/12/2026 a pedido do cliente, que vai refazê-la de outra forma (o código antigo está no git, commit `25dd42d`, `services/analise_fiado_service.py`). Para a nova: **o cliente é o código do WebPostos, não o nome** — a grafia muda e viraria um que zerou e outro que passou a dever (OBRAPLAN, 12/12/2026).

## Fluxo de Caixa Projetado

`GET /fluxo-caixa-projetado`. Jan→mês atual é real, do mês atual em diante é projetado pela média dos N meses realizados. Dois tipos de análise (Fluxo de Caixa = todos os grupos; Margem Bruta = grupos 4/5/6 + linha de MB).

**Matricial com vários meses** (23/12/2026): `/matricial` soma um ou vários meses do ano numa matriz só, com o filtro de caixinhas `components/filtro_meses.html` (`mes` repetido na URL; nenhum = todos). Abre no último mês com lançamento. Setas: um mês anda mês a mês, vários vão aos mesmos meses do ano vizinho, apagadas onde não há dado. O detalhamento recebe os meses separados por vírgula. Conta que trocou de nome no período sai **numa linha só**, com o nome mais recente.

**Contas que entram na projeção**: coluna `projetar boolean NOT NULL DEFAULT true` em `contas_gerenciais` (`migrations/adicionar_projetar_contas_gerenciais.sql`). Checkbox na coluna "Proj." do grid (só nas linhas de conta) e também na tela de Contas Gerenciais — os dois gravam no mesmo campo. Desmarcada, os meses projetados saem **em branco** (valor 0, que o template já renderiza vazio) e não somam nos totais. Vale para os **dois** tipos de análise. Endpoint: `PUT /api/contas-projecao`. Ao marcar/desmarcar a página recarrega (totais são calculados no servidor); o estado visual — tipo de análise, analítico/sintético e filtro de grupos — é preservado via `sessionStorage`.

**Detalhamento nos meses realizados** (06/11/2026): cada valor **real** de uma linha de conta abre a janela de detalhamento (componente `templates/components/detalhamento_fluxo.html`, endpoint `GET /api/matricial/detalhamento`) com `escopo=conta` — a conta em **todas as filiais** naquele mês, em grade, e da grade um clique desce aos lançamentos do posto. É `conta` e não `celula` porque a tela é da empresa inteira (sem filtro de filial): o número da célula é a soma das filiais, e `celula` sem filial misturaria os lançamentos de todos os postos sem dizer de qual é cada um. Meses projetados, células zeradas e linhas calculadas (total do grupo, MB, totais) não abrem. Como aqui o mês muda de coluna para coluna, a célula leva `data-ano`/`data-mes`, que o componente usa no lugar de `det_ano`/`det_mes` (a página define só o ano; `det_mes` vazio). O período do clique fica em `detAno`/`detMes` para a descida da grade aos lançamentos consultar o mesmo mês. Mês sem PDF analítico abre o aviso padrão.

## Variações do Fluxo de Caixa (15/12/2026)

**Permissão** (15/12/2026): a rota exige `FINANCEIRO/VARIACOES` (580) — antes só conferia a sessão e qualquer usuário logado entrava pelo endereço. Quem tem o Matricial (`FINANCEIRO/MATRICIAL`) recebe Variações junto: `migrations/variacoes_acompanha_matricial.sql`, re-executável (rodar de novo depois de conceder o Matricial a alguém).

`GET /variacoes` (`variacoes` em `routes/financeiro_routes.py`, `templates/variacoes.html`): um bloco por grupo gerencial, **meses nas linhas** e contas nas colunas, com a coluna TOTAL do mês. Ganhou o que o matricial já tinha:

- **Linha TOTAL no rodapé** (`<tfoot>`): soma de cada conta e do TOTAL em todos os meses da tela (`totais_contas` / `total_geral`, calculados na rota, nunca gravados). Fica fora do mapa de calor, que continua lendo só o `tbody`.
- **Detalhamento ao clicar**, com o componente `components/detalhamento_fluxo.html` (`det_ano`/`det_mes` vazios: o mês vem de `data-ano`/`data-mes` de cada célula, como no Projetado). Célula de conta **sem filial** no filtro → `escopo=conta` (a conta em grade por filial, porque o número é a soma de todas); **com filial** → `escopo=celula` daquela filial. Célula da **coluna TOTAL** → `escopo=grupo`: todas as contas do grupo naquele mês, em todas as filiais (ou só na filtrada, via `data-filial`). Zeros não abrem; a linha TOTAL do rodapé também não (soma vários meses e o endpoint consulta um mês só).
- Conferido na EMP015: Entradas Operacionais jan/2026 = 812.825,62 na tela e no detalhamento. Desde 23/12/2026 são 1.149.142,14: na MUB a **Antecipação de Recebíveis** saiu da 2/14 para a **1/11** (`migrations/antecipacao_recebiveis_grupo1_emp015.sql`); cargas novas da MUB devem usar a 1/11.

> **Armadilha**: `contas_gerenciais` tem **triggers** que bloqueiam `INSERT` e `DELETE`, e um terceiro que impede alterar as colunas-chave no `UPDATE`. A tabela é alimentada pela importação. Portanto **nada de upsert** nela — só `UPDATE`, e tratar `rowcount == 0` como "conta não existe no cadastro".

## Crédito (workflow de análise de crédito de novo cliente)

Botão vinho no menu do Financeiro, ao lado do CR (`GET /credito/menu`). Duas opções: **Cadastrar Análise de Crédito** e **Aprovar Análise de Crédito**.

- Uma tabela só, `credito_analises` (`migrations/criar_tabelas_credito.sql`), transcrevendo o formulário em papel "Cadastro e Análise de Crédito | Novo Cliente" da Rede Lucena: identificação, crédito solicitado, capacidade financeira, risco/birô, parecer do analista e decisão final. Nada de limite "efetivo" derivado — o recomendado (analista) e o aprovado (decisão) ficam lado a lado.
- Permissões (`FINANCEIRO`): `CREDITO_MENU` 1500, `CREDITO_CADASTRAR` 1510, `CREDITO_APROVAR` 1520. O menu abre com **qualquer uma** das duas últimas. Nenhuma foi concedida — só bypass de superusuário.
- Fluxo: cadastrar grava `status = 'PENDENTE'` + analista/data. Quem tem `CREDITO_APROVAR` decide em `APROVADO` / `APROVADO_COM_CONDICAO` / `REPROVADO`, e a **observação é obrigatória nos dois sentidos** (é ela que explica a decisão depois). `REPROVADO` zera limite e prazo no backend, não só na tela.
- **Análise decidida não volta a ser editada** — a trava está no POST de `credito_analise_form` (não só no `disabled` dos campos), para que o que valeu na decisão fique como estava.
- Rotas em `routes/financeiro_routes.py`, seção "CRÉDITO"; as listas de opção ficam em `CREDITO_OPCOES` (tela e gravação leem a mesma lista; no banco são `character varying` livres). Templates: `menu_credito.html`, `credito_analises.html`, `credito_analise_form.html`, `credito_aprovacoes.html`, `credito_decisao.html`.
- `base.html` **não** renderiza flash — cada tela renderiza o seu bloco `get_flashed_messages`. Sem isso, `flash()` some sem aviso.

## Empréstimos e Financiamentos

Reconstruído do zero em 23/09/2026 — o modelo antigo (carência, modalidade de cálculo PRICE/SAC,
indexador/spread) nunca tinha migration versionada e virou um modelo de **planilha**, a pedido do
cliente. Botão no menu do Financeiro (`GET /emprestimos-financiamentos/menu`).

- Duas tabelas (`migrations/refazer_emprestimos_financiamentos.sql`): `financeiro_emprestimos`
  (contrato: empresa, descrição, valor contratado, quantidade de parcelas, data do primeiro
  vencimento, ativo) e `financeiro_emprestimos_parcelas` (uma linha por parcela: nº, vencimento,
  principal, juros, `pago`, data de pagamento). **Total nunca é coluna** — é sempre
  `valor_principal + valor_juros`, calculado na consulta (convenção do projeto).
- **Cadastrar o contrato gera as parcelas na hora**, não é um passo separado como era antes
  (`services/emprestimos_service.py`, `gerar_parcelas`). Vencimentos no mesmo dia do mês da data
  base (`somar_meses`, dia clampado ao fim do mês quando o mês de chegada é mais curto — base dia
  31 cai em 30/11, depois 31/12). Cada linha é editável depois, célula a célula, como planilha —
  inclusive o vencimento sugerido.
- **"Valor da parcela" é sugestão editável, não é só a divisão travada** (pedido do cliente,
  23/09/2026): o campo nasce com `valor_contratado / (quantidade_parcelas - meses_carencia)`,
  recalculado ao vivo em JS enquanto o usuário mexe em valor/quantidade/carência — mas ao digitar
  direto nele a sugestão para de se sobrescrever (`parcelaTocada`, zerado só ao abrir "+ Novo
  Contrato" de novo). O banco frequentemente embute uma taxa e a parcela real não bate com a
  divisão pura; o valor que estiver no campo na hora de salvar (sugerido ou corrigido à mão) vai
  **igual para todas as parcelas sem carência** — sem tentar reconciliar com o valor contratado
  (a diferença é o próprio motivo de existir o campo). Backend recalcula a mesma divisão como
  fallback, se a tela mandar `valor_parcela` vazio/zero.
- **Carência** (`meses_carencia` em `financeiro_emprestimos`, `migrations/adicionar_carencia_emprestimos.sql`):
  as primeiras N linhas geradas nascem com `valor_principal = 0` — o valor contratado é dividido
  só entre as `quantidade_parcelas - meses_carencia` linhas restantes (`quantidade_parcelas`
  continua sendo o total de linhas, carência incluída). **Não existe carência de juros separada**:
  `valor_juros` nunca é calculado automaticamente neste modelo — nasce zerado em toda linha e é
  digitado à mão —, então um segundo campo não teria efeito nenhum na geração (decisão do
  cliente). Na grade, as linhas de carência ganham fundo amarelo claro e um 🕓 ao lado do número.
- Não existe mais tela de "Pagamentos" separada: **pago é o checkbox da própria parcela**
  (`PUT /api/emprestimos/parcelas/<id>`), que também grava `data_pagamento` (mantém a data já
  gravada se já estava paga; limpa se desmarcar). Excluir contrato é **soft delete** (`ativo =
  false`) — nunca apaga parcela.
- **Grade de parcelas no mesmo princípio visual de Conferir Caixas** (pedido do cliente,
  23/09/2026, `templates/financeiro_emprestimos_parcelas.html`): a primeira versão desenhava
  `<input>` com borda e fundo próprios, parecendo formulário dentro da tabela. Agora o `<input>`
  é sem borda e com fundo transparente — só a `<td>` tem cor —, então a célula parece texto normal
  e só se revela como campo de digitação no clique (fundo amarelo claro + contorno,
  `box-shadow: inset`). Zebra no corpo da tabela (par/ímpar), linhas pagas/carência sobrepõem a
  zebra por virem depois no CSS. **Salva no blur/change, sem recarregar a página** — Total da
  linha, rodapé (soma de principal/juros) e o contador "Pagas" são recalculados em JS na hora,
  e um aviso flutuante no canto (`badge-salvo`/`badge-erro`, mesmo padrão de Conferir Caixas)
  confirma o resultado. O botão "Salvar" por linha que existia antes foi removido — cada campo
  salva sozinho ao perder o foco (texto) ou ao mudar (data, checkbox).
- **Valor total / valor pago / falta pagar** no final da tela: não em cards lado a lado, e sim
  numa coluna só (um bloco alinhado à direita, uma linha por total — padrão de fechamento de
  nota), cor neutra/verde/vermelho. Soma de `principal + juros` de todas as parcelas, das
  marcadas e das não marcadas como pagas. `pago + em_aberto`
  fecha sempre com a soma de todas as parcelas (não necessariamente com `valor_contratado`, que é
  só o valor original do contrato — ver "Valor da parcela" acima). Calculado no backend na
  primeira carga e recalculado em JS (`recalcularRodape`) a cada edição, sem reload.
- Permissões (`FINANCEIRO`): `CADASTRO_EMPRESTIMOS_FINANCIAMENTOS` 68, `CONSULTA_EMPRESTIMOS_FINANCIAMENTOS`
  69 (existiam no banco desde antes, sem migration — a reconstrução as versionou pela primeira
  vez, com `ON CONFLICT DO NOTHING` para não invalidar concessões já feitas). A trava vale nos 4
  endpoints de gravação (`POST/PUT/DELETE /api/emprestimos*`, 403), não só no menu.
- **Os 16 contratos reais da Vilela (EMP011) e da 30 Set CZ (EMP012)** — R$ 14,8 milhões
  contratados — foram migrados automaticamente para o modelo novo, não descartados. As 3 tabelas
  antigas viram `financeiro_emprestimos_legado` / `_parcelas_legado` / `_pagamentos_legado`
  (arquivo morto, fora do alcance da aplicação, RLS mantido) em vez de serem apagadas — sem seed
  nem migration anterior para reconstruir se o DROP desse errado. Instituição (Santander, BB,
  CEF...) não virou campo próprio — ficou dentro da descrição (`"VILELA LA — SANTANDER"`), anexada
  na migração.
- Templates: `financeiro_emprestimos.html` (lista de contratos + resumo + "+ Novo Contrato" inline)
  e `financeiro_emprestimos_parcelas.html` (grid da planilha, um contrato por vez).

## Importação Analítica do Fluxo de Caixa (WebPostos)

`Financeiro → Fluxo de Caixa → Importações → Importar PDF WebPostos Analítico`
(`GET/POST /importacoes/pdf-analitico`, `Importa_Fluxo_Caixa_PDF_Analitico` em `importa_web_postos.py`).

O relatório "Tipo: Analítico" traz as **mesmas contas** do sintético e, embaixo de cada conta,
os lançamentos que a compõem:

    1.01.03 - RECEBIMENTO CARTÃO CREDITO                     14.395,57
    REC REM 006072 CAR MASTER CREDITO       03/08/2026            160,00

Por isso a importação analítica alimenta os **dois níveis na mesma transação**: as contas vão
para `importacoes` com o `historico` no formato exato que o sintético gravaria (é o que faz a
classificação automática, a remoção de sintéticas e a auditoria continuarem valendo sem
duplicar código), e os lançamentos vão para `importacoes_detalhamento`.

**Duas tabelas, espelhando o par `importacoes` → `lancamentos`**
(`migrations/criar_tabelas_fluxo_caixa_detalhamento.sql`, RLS habilitado):

| | |
|---|---|
| `importacoes_detalhamento` | temporária — a importação enche |
| `lancamentos_detalhamento` | definitiva — só recebe na transferência |

**Na transferência a substituição é por filial + mês**, nunca pela empresa: importar o analítico
de um posto só troca aquele posto naquele mês e deixa os demais como estão. O detalhamento
antigo sai por `(filial, ano, mês)` **do que está chegando** — e não pela lista de conflitos,
que só enxerga períodos com linhas em `lancamentos`: um período com detalhamento e sem
lançamento (apagado por fora) passaria batido e o detalhe velho ficaria somando junto com o novo.

> **As duas andam sempre juntas.** Detalhamento sem a sintética correspondente não tem como
> ser conferido, e sintética sem detalhamento faz a célula do matricial abrir vazia. Por isso
> **os quatro** pontos que apagam `importacoes` apagam o detalhamento na mesma transação:
> PDF sintético, PDF analítico, CSV O Closet (`importa_ocloset.py`) e "Limpar Importações".
> A transferência move os dois e apaga os dois.

**A filial é uma propriedade do documento, e o título NÃO é a filial.** O texto é lido inteiro
antes de ser interpretado, só para responder a uma pergunta: existe alguma linha `Filial:`?

| Documento | O que acontece |
|---|---|
| quebrado por filial (`Filial: BONITO I` a cada seção) | importa; a tela lista as filiais lidas, e avisa em destaque quando veio **uma só** — a transferência substitui apenas ela |
| **sem nenhuma** `Filial:` | **recusado**, com a instrução de reemitir marcando as filiais |
| com `Filial:` **sem cadastro** em `nome_filial_importacao` | **pergunta antes de gravar** (`FiliaisNaoCadastradas`): "Ignorar e importar as demais" ou "Cancelar". Ignorada, a seção inteira dela é pulada até a próxima `Filial:` |

Filial sem cadastro é o caso da **VM TRANSPORTES E SERVIÇOS** no relatório da Vilela (EMP011):
outra empresa, que não controlamos e nunca vai virar filial. A checagem roda **antes** do
DELETE de `importacoes`, e entre a pergunta e a confirmação o PDF fica guardado em
`PASTA_TMP_PDF_ANALITICO` + token (mesmo padrão de Abastecimentos), para não pedir o upload
de novo. A função recebe agora o **caminho** do PDF (`caminho_pdf`), não o arquivo do
formulário — quem cuida do temporário é a rota.

> **Armadilha que já custou caro (03/09/2026).** Uma primeira versão, ao não achar `Filial:`,
> usava o **título** como filial se ele casasse com `nome_filial_importacao`. Mas o título é a
> razão social de quem emitiu — "POSTO FELIPE CAMARÃO" na EMP011, "CONCEICAO I" na EMP010 — e
> nas duas empresas ele coincide com o nome de uma filial. Resultado: o fluxo da **EMP011
> inteira** (10,7 milhões de recebimento, o consolidado das 9 filiais) foi gravado dentro da
> **filial 4**, que sozinha faz ~1,1 milhão, e ainda apagou o que a filial 4 tinha em 08/2026.
> Sem quebra por filial o relatório é o consolidado da empresa: não há o que adivinhar.

**Saldo inicial do relatório** (26/12/2026, `services/saldos_iniciais_fluxo_service.py`, `migrations/criar_fluxo_caixa_saldos_iniciais.sql`): lido do cabeçalho do PDF analítico, por filial e mês, em `importacoes_saldos_iniciais` → `lancamentos_saldos_iniciais` na transferência (período que chega sem saldo mantém o antigo). O cabeçalho não diz se o saldo é da filial ou do relatório inteiro: só grava quando o "Saldo" (movimento) dele é igual ao movimento das contas da filial; as demais são listadas na tela. **Não há saldo por banco no relatório**, e o saldo do WebPostos não é o real (Bonito I, 08/2026: −1.211.012,38, contra ~274 mil em Saldos); serve de comparação a **variação diária**: Σ `lancamentos_detalhamento` do posto no dia = variação do saldo do sistema em Saldos (todas as contas, com SALDO CONTA/WEB), ao centavo quando os dois lados foram lançados. A comparação está em **Auditar Saldos**.

**Importar zero contas é erro explícito**, não sucesso — antes a tela dizia "concluída" e a
consulta abria vazia, sem ninguém saber por quê.

**Exclusões**: `GET/POST /exclusoes` também leva o detalhamento junto. As chaves
`(filial, ano, mês, histórico)` são lidas **antes** do DELETE — o detalhe se liga à conta pelo
histórico, não por `id_lancamento`, e depois da linha apagada não haveria de onde tirá-las. Só
sai o detalhe que ficou **órfão**: se outra linha com o mesmo histórico continua no período, o
detalhamento ainda explica alguma coisa e fica.

**Conferência**: `auditoria_detalhamento` compara, conta a conta, a soma dos detalhes com o
valor da conta. A tela mostra as divergentes e as sem detalhe, e a **transferência é negada**
(no endpoint, não só na tela) enquanto alguma conta não fechar — detalhamento que não explica
o valor da célula é pior que detalhamento nenhum. As linhas do PDF que não casaram com nenhum
padrão são listadas na auditoria, para a diferença não sumir calada.

**Reclassificação de Lançamentos** (17/11/2026, `reclassificacoes_lancamentos`,
`migrations/criar_reclassificacoes_lancamentos.sql`, serviço
`services/reclassificacao_lancamentos_service.py`, tela em **Financeiro → Cadastros →
Reclassificação de Lançamentos**): a classificação automática decide pela conta; a regra desce ao
lançamento. Texto contido na descrição do detalhe (+ conta do WebPostos opcional) → na importação
analítica, logo depois da classificação automática, cada lançamento que casa gera, em `importacoes`
**e** no detalhamento: `<conta de origem> - ESTORNO P/ <DESTINO>` (sinal invertido, mesma
classificação da origem — zera o lançamento na conta sem apagá-lo do detalhe) e
`RECLASSIFICADO - <DESTINO>` (valor original), que a classificação automática (de-para) leva à conta
gerencial. A tela grava o grupo/conta do destino direto nas Classificações Automáticas. Tudo o que é
gerado tem `complemento = 'Reclassificação de lançamento'` e reaplicar apaga e refaz (não duplica);
o botão **Reclassificar** da tela de Importações também reaplica. Não mexe no que já foi transferido
— para um mês antigo, reimportar. Carga EMP012: `TECNOFORT` (o WebPostos grafa sem o E) na
`2.03.03.003` → INVESTIMENTOS → 5/1, que foi renomeada de "Moveis e Utensílios" para
"Investimentos". Em 10/2026 são 6 lançamentos, R$ 19.000.

`propagar_classificacao_detalhamento` copia grupo/conta da conta sintética para os seus
detalhes, ligando por `(filial, ano, mês, historico)`. Sem isso a célula do matricial, que é
lida por `(grupo, conta)`, não acharia o detalhamento.

**Drill-down no matricial** (`GET /api/matricial/detalhamento`, parâmetro `escopo`): o que
se clica define o alcance — **clicar no título alarga**.

| Clique | `escopo` | O que abre |
|---|---|---|
| célula de valor | `celula` | as contas do WebPostos que compuseram aquele valor **naquela filial**, cada uma expansível nos seus lançamentos |
| descrição da conta | `conta` | a mesma conta gerencial em **todas as filiais**, em grade (contas do WebPostos × filiais) |
| cabeçalho do grupo | `grupo` | o grupo inteiro em todas as filiais, um bloco por conta gerencial |

Os dois escopos largos **ignoram o filtro de filial da tela** de propósito: o sentido de clicar
no título é justamente ver todas. A janela larga tem largura **pelo conteúdo**
(`width: fit-content`, teto de 98vw): com 23 filiais ela toma a tela e rola para o lado; com
uma filial só ela encolhe, senão o número ficaria no fim de uma faixa vazia. A coluna do rótulo
tem largura **fixa**, na variável `--col-rotulo` (380px) — a de TOTAL gruda em
`left: var(--col-rotulo)`, então rótulo elástico, ou a medida repetida em dois lugares, faria
as duas se sobreporem. E ela **não encolhe as colunas para caber**: como em `matricial.html`, a coluna do rótulo e a de TOTAL ficam congeladas
(`position: sticky`) e as filiais deslizam para o lado. Duas armadilhas já corrigidas nela: o
`padding` lateral do corpo deixava uma faixa da coluna vizinha aparecer por baixo da coluna
congelada (por isso `padding-left/right: 0` só no modo largo), e sem `z-index` explícito as
células comuns — que vêm depois no DOM — passavam por cima das congeladas ao rolar. A grade repete o **desenho de bloco** do matricial: barra cinza com o nome da conta gerencial e
os nomes das filiais, as contas do WebPostos, o **total embaixo** (não em cima) e um respiro de
28px antes do bloco seguinte, fechando num **TOTAL GERAL amarelo**. Cada bloco carrega a sua
própria faixa de nomes de filial — um `<thead>` único ficaria dez linhas acima e a leitura se
perderia. O total geral só aparece com mais de um bloco: com um só, repetiria o total do bloco.
A grade usa o **mesmo mapa de calor** do matricial
(`corDetalheExcel`, a curva de `getColorExcel`), **só nas linhas de conta do WebPostos** (as
barras e os totais ficam de fora, como no matricial), por linha e com a coluna TOTAL fora da
escala — cada conta se compara de filial a filial. Da grade, um clique numa célula desce até os
lançamentos daquela conta naquela filial, com "← Voltar à grade" (que repinta o mapa de calor,
senão a grade voltaria cinza).

Tudo vem de `lancamentos_detalhamento`, logo só existe nos meses importados pelo PDF analítico;
trecho sem detalhamento abre com o aviso, não com uma janela vazia.

**A janela é um componente compartilhado**, `templates/components/detalhamento_fluxo.html`
(CSS + markup + JS). Cada tela define `det_ano`/`det_mes` antes do `{% include %}` — é o
recorte que ela consulta. Duplicar o bloco no segundo template faria as duas divergirem na
primeira correção.

**Resultado por Margem Bruta** usa o mesmo componente: as linhas **DESPESAS** (grupo 4),
**INVESTIMENTOS / AMORTIZAÇÕES** (5) e **ANTECIPAÇÃO DIVIDENDOS** (6) abrem o detalhamento —
a célula, o grupo naquela filial; o nome da linha **e a coluna TOTAL**, o grupo em todas (o
TOTAL é justamente a soma das filiais, então abre o mesmo alcance do nome). **MB e os RESULTADOS não
abrem**: MB vem das vendas diárias (`mb_diarias_por_filial`, não de `lancamentos`) e os
RESULTADOS são somas das linhas de cima — não há detalhamento a mostrar. É o que a chave
`grupo` de `montar_linha` diz: sem grupo, sem clique.

O filtro de filial do endpoint vale **sempre que for enviado**, e as colunas da grade
acompanham: célula de um posto abre uma coluna só, e não 22 colunas de zero ao lado dela. Os
cliques de título do matricial simplesmente não mandam filial — é isso que os faz mostrar
todas.

**Carga de 03/09/2026 (EMP010, 08/2026)**: 1.171 contas e 11.475 lançamentos, 23 filiais,
262 sintéticas removidas, 909 contas analíticas — **zero divergência**, soma dos detalhes
igual à soma das contas (−178.422,41) e igual ao movimento do PDF. Leva ~3 min (229 páginas
+ gravação no banco remoto).

## Conferir Caixas — leitura do detalhamento

Célula cujo valor é soma de um detalhamento (`caixas_lancamentos_detalhe` /
`caixas_controles_detalhe`) era marcada por um cantinho dobrado. Virou um **olho de 8px no
canto superior esquerdo**, com `opacity: .35` que só sobe no hover. **Esquerdo, não direito**:
o valor é alinhado à direita, e desse lado o olho disputa espaço justamente com o número que
precisa ser lido — mesmo motivo pelo qual o cantinho antigo já ficava à esquerda. É `<span>`
de verdade, não pseudo-elemento: pseudo não recebe clique.

| Clique | O que abre |
|---|---|
| **olho da célula** | o que compõe aquele valor **naquele dia** |
| **nome da coluna** ("PERSONAL CARD", "DESPESA ITAU") | todo o detalhamento da coluna **no mês**, agrupado por dia |

O nome só fica clicável quando há detalhamento no mês (`colunas_com_detalhe_forma` /
`_controle`, tiradas da mesma consulta que já marcava as células) — senão o clique abriria uma
janela vazia. Um endpoint só serve os dois: `GET /api/caixas/detalhe-item`, com `data` para a
célula e `ano`/`mes` para a coluna.

**Olho do dia** (botão 👁 da linha, `dias_com_soma`): fica verde quando o dia tem **qualquer**
detalhamento, nas formas de recebimento **ou** nos controles adicionais — basta uma linha.
Exigia mais de uma linha ("a célula é uma soma"), e a despesa única dos controles (R$ 45 com a
explicação, Serra Grande 18/09/2026) deixava o olho apagado. Ao salvar no ✎,
`atualizarCelulaGrade` acende/apaga o olho do dia na hora.

**Σ de linha e de coluna** (só na tela, nada gravado): o Σ ao lado do olho liga caixinhas nas
células do dia; o Σ embaixo do nome de cada coluna (formas, TOTAL, TOTAL CX, FALTAS e controles)
liga na coluna inteira. A barra flutuante soma o que estiver marcado. A coluna é identificada
pela posição (`cellIndex` — as linhas de dia não têm colspan) em `colunasSomando`, e
`recalcularAlvosSoma` decide cada célula como "linha ligada **ou** coluna ligada": desligar a
linha não pode apagar a marca de uma célula cuja coluna continua somando.

Duas armadilhas dessa tela:

- O olho precisa ser criado e removido também em `atualizarCelulaGrade`, quando o ✎ cria ou
  apaga linhas — senão só apareceria no recarregar.
- `escapeHtml` mora dentro do bloco `{% if editavel %}` e **não existe para quem só consulta**;
  a janela usa um `mdiEscape` próprio. Pelo mesmo motivo, cuidado ao escrever `{% if ... %}`
  dentro de comentário JavaScript no template: o Jinja lê a tag e quebra a página.

## Faltas de Caixa — importação da planilha do WebPostos (23/10/2026)

Sem relação com a coluna **FALTAS** de Conferir Caixas (digitada pelo próprio caixa) —
aqui o dado vem pronto do relatório "Sobras e Faltas de Caixa" do WebPostos: uma aba, um
bloco por filial (`Filial: NOME`), dentro dele um bloco por funcionário (`Funcionário:
MATRICULA - NOME`) com as linhas Data/Turno/PDV/Sobra/Falta e um "Subtotal:" no fim.

**Submenu Importar / Consultar** (26/11/2026, `menu_faltas_caixas`,
`migrations/criar_submenu_faltas_caixas.sql`): a tela única original (upload + grade)
separou, pedido do cliente, como Capacidade de Tanques — Importar é só o formulário de
upload; Consultar é a grade mensal, só leitura. Permissões (`FINANCEIRO`):
`MENU_FALTAS_CAIXAS` 515, `IMPORTAR_FALTAS_CAIXAS` 516, `CONSULTAR_FALTAS_CAIXAS` 517. A
antiga `FALTAS_CAIXAS` (504) **não mostra mais tela nenhuma** — Clécia (74, EMP012), única
concessão existente, ganhou as duas novas no lugar.

`services/caixas_faltas_sobras_service.py` lê a planilha (`ler_planilha_faltas_sobras`) e
grava em `caixas_faltas_sobras` (`sobra` sempre ≥ 0, `falta` sempre ≤ 0 — a diferença do
dia é `sobra + falta`, calculada na consulta, nunca persistida). O nome da filial na
planilha casa com `filiais.nome_filial_importacao` (mesmo campo da importação do WebPostos
em `importa_web_postos.py`) **já normalizado** — filial sem bater (planilha de outra
empresa no mesmo arquivo, ou nome truncado em `nome_filial_importacao`) é ignorada e
listada na mensagem de importação, não interrompe o resto. Reimportar substitui o
**período da planilha** por filial (`DELETE ... WHERE data BETWEEN data_min AND data_max`
daquela filial, depois insere) — não duplica.

**Importar** (`GET/POST /caixas/faltas/importar`, `templates/importar_faltas_caixas.html`):
só o formulário de upload (.xlsx) e a mensagem do resultado, com link para a consulta.

**Consultar** (`GET /caixas/faltas/consultar`, `templates/consultar_faltas_caixas.html`):
filtro Filial/Mês/Ano, grade **dias nas linhas** (do jeito da planilha de referência do
cliente) × **funcionários nas colunas**, cabeçalho amarelo, negativo em parênteses
(`R$ (x,xx)`), dia sem nenhum lançamento em **R$ -**, TOTAL DO DIA na última coluna e TOTAL
no rodapé. O rótulo da coluna é o **primeiro nome** do funcionário (desempatado com a
palavra seguinte só em colisão, `nomes_exibicao`) — não reproduz apelidos manuais que
porventura existam numa planilha de referência (ex.: alguém com nome "ANTONIO XAVIER..."
vira coluna "ANTONIO", não "XAVIER"). Ordem das colunas: alfabética pelo rótulo — a
planilha de referência do cliente tinha uma ordem manual própria, sem regra derivável do
arquivo.

**Mês de caixa flexível** (23/12/2026, `caixas_faltas_periodos`,
`migrations/criar_caixas_faltas_periodos.sql`, `services/caixas_faltas_periodos_service.py`):
não é o mês de calendário. O **fim** de cada mês é definido por empresa em **Faltas de
Caixa → Fechamento dos Meses** (`/caixas/faltas/periodos`, mesma permissão
`IMPORTAR_FALTAS_CAIXAS`, sem permissão nova); o **início é sempre o dia seguinte ao fim do
mês anterior**, calculado e nunca gravado. Só há linha para o mês diferente do padrão, que é
o dia **25** (`DIA_FIM_PADRAO`); voltar ao 25 apaga a linha. O fim aceita do dia 10 do mês ao
dia 9 do seguinte (servidor e CHECK), o que impede dois meses de se cruzarem. Mudar um mês
passado reorganiza a consulta dele, sem mexer nos lançamentos. A Consulta abre no mês de
caixa de hoje, mostra o período ao lado do filtro e oferece o ano seguinte (janeiro pode
começar em dezembro). Carga EMP012: dezembro/2026 termina em 22/12 e janeiro/2027 em 24/01
(janeiro = 23/12 a 24/01; fevereiro começa em 25/01). Até 26/11/2026 a quebra fixa estava um
dia adiantada (25 a 24); o cliente confirmou que o normal do WebPostos é fechar no dia 25.

**Funcionários e transferência de filial** (26/11/2026,
`migrations/criar_funcionarios_faltas_caixas.sql`, botão **Funcionários / Transferências**
no submenu, `GET/POST /caixas/faltas/funcionarios`, `IMPORTAR_FALTAS_CAIXAS`): cada
importação cadastra sozinha (`_sincronizar_funcionarios`, em
`services/caixas_faltas_sobras_service.py`) quem apareceu na planilha e ainda não tinha
cadastro em `caixas_faltas_sobras_funcionarios` — a identidade é pelo **nome**, não pela
matrícula da planilha: testado com os dados reais da EMP012, a mesma matrícula (ex.:
"00008") é gente diferente em postos diferentes — cada posto numera os próprios
funcionários do zero no WebPostos, então a matrícula não identifica ninguém na empresa
toda (o cliente confirmou: "o código não serve para nada para nós"). O nome funciona
bem nos dados reais (só 2 de 73 colidiram, ambos incompletos — "CARLOS", "PAULO" — a
corrigir na origem); depende de vir **igual** em toda planilha, senão a mesma pessoa com
grafias diferentes não casa.

Não é o `funcionarios`/`funcionarios_movimentacoes` do RH (ali a identidade é a
matrícula, única por empresa, `funcionarios_empresa_matricula_unica`) — tabela própria,
`caixas_faltas_sobras_funcionarios` (nome, filial atual) e
`caixas_faltas_sobras_funcionarios_movimentacoes` (histórico: data, filial de origem e de
destino). **Transferir** grava o movimento, atualiza a filial atual e, na mesma
transação, **recalcula automaticamente** (`recalcular_filial_faltas_funcionario`) o
`cod_filial` de todo o histórico já importado daquele nome em `caixas_faltas_sobras`: por
segmento de tempo entre transferências, antes da data informada fica na filial de
origem, a partir dela na de destino, até a próxima transferência que existir (ou para
sempre, se for a última). A planilha continua gravando a filial de cada lançamento tal
como vem do WebPostos — é a transferência que sobrepõe isso quando o posto de origem não
atualiza a tempo. Backfill de quem já tinha Faltas de Caixa importada antes dessa
funcionalidade: 73 funcionários da EMP012, filial atual = a do lançamento mais recente
de cada nome.

## Exclusões de lançamentos

`GET/POST /exclusoes`. No primeiro acesso, sugere o **último** período com dados (`ORDER BY ano DESC, mes DESC LIMIT 1`) — mesmo critério da consulta matricial. Antes não marcava nada e o navegador exibia a primeira `<option>`, que no combo de meses (crescente) era o mês **mais antigo**; além disso a grade não vinha filtrada. A sugestão só entra quando ano e mês vêm ambos vazios.

---

# Módulo Operações

## Bloquear Movimentações

Botão vermelho no menu de Operações (`OPERACOES/BLOQUEAR_MOVIMENTACOES` 490). Tela `templates/bloquear_movimentacoes.html` (`GET /operacoes/bloqueios`): seletor de mês/ano e um checkbox "Bloqueado" por dia do mês, salvo na hora por `POST /operacoes/bloqueios/alternar`.

- Bloqueio é **por empresa e por data** (`operacoes_bloqueios`, uma linha = bloqueado; desbloquear apaga a linha). `migrations/criar_tabela_operacoes_bloqueios.sql`.
- Botão **"Bloquear tudo até aqui"** em cada linha (`POST /operacoes/bloqueios/bloquear-ate`): fecha aquela data e todas as abertas atrás dela, parando no limite do bloqueio automático. É o atalho para a regra da importação em Saldos; sem ele seria um clique por dia, fins de semana inclusive. Idempotente (`ON CONFLICT DO NOTHING`), e a tela recarrega porque o intervalo pode passar do mês exibido.
- **Bloqueio automático após 10 dias** (`DIAS_LIMITE_BLOQUEIO`, em `services/bloqueios_service.py`): data mais antiga que isso conta como bloqueada esteja ou não na tabela, e o endpoint recusa desbloquear (403). Na tela esses dias aparecem marcados, desabilitados e com o selo "automático". As regras ficam todas nesse serviço (`data_bloqueada`, `datas_bloqueadas`, `datas_bloqueio_pendentes`, `msg_data_bloqueada`) porque Operações e Financeiro precisam da **mesma** conta.
- Data bloqueada não grava mais nada em Informar Medições, Informar Compras e Informar Descarregos — as telas continuam abrindo, com aviso e campos desabilitados. A trava real está nos **pontos de gravação** (POST das telas, o ajax-salvar de medições e as 2 exclusões), via `data_bloqueada()` / `msg_data_bloqueada()`. **Informar Preço de Compra não obedece ao bloqueio** (18/12/2026, pedido do cliente), nem ao manual nem ao automático de 10 dias: a Logística precisa do preço do dia para montar carregamentos. A trava dele é própria: data com mais de **7 dias** não grava mais (`DIAS_LIMITE_PRECO_COMPRA`, `preco_compra_travado()`), na tela e no ajax-salvar. Nas exclusões vale a data do **próprio lançamento**, não a data em tela.
- É o que libera a importação dos valores de estoque em Financeiro → Saldos.

## Compras: em Operações e em Logística (23/12/2026)

O botão Compras do menu de Operações abre um primeiro nível (`menu_compras`, `/operacoes/compras/menu`) com duas portas: **Compras em Operações** (`menu_compras_operacoes`, as cinco telas de sempre, nas mesmas URLs e permissões) e **Compras em Logística** (`menu_compras_logistica`). Quem só pode uma entra direto nela, e o Voltar pula o primeiro nível (`url_voltar_compras`). O Voltar das telas de compras aponta para `menu_compras_operacoes`.

**Compras em Logística → Acompanhar Carregamentos**: cópia da tela da Logística em código separado (`routes/compras_logistica_routes.py`, no blueprint de Operações; `templates/compras_logistica/`), para mudar aqui sem mexer lá. **Só consulta** (decisão do cliente): lista com setas, filtros e o detalhe de cada carregamento com QR Codes e comprovantes para ver, sem impressão; as rotas são só GET e nada muda no carregamento (só se anota quando foi visto, abaixo). São os mesmos carregamentos; da Logística vêm importados os estágios, o `SQL_PAGO` e as leituras auxiliares. Permissão `OPERACOES/COMPRAS_ACOMPANHAR_CARREGAMENTOS` 406 (`migrations/permissao_compras_logistica.sql`), concedida só à Heloísa na EMP010 (`migrations/conceder_compras_logistica_heloisa.sql`).

**Período por datas** na lista (23/12/2026): Data inicial / Data final embaixo do mês/ano, sugeridas com hoje, com setas que andam as duas um dia. A tela abre pelo **mês**; as datas só valem com `periodo=1` (mexer numa data, nas setas ou em Filtrar por data) e o filtro que não vale fica apagado.

**Compras em Logística → Resumo de Compras** (23/12/2026, `/operacoes/compras-logistica/resumo`, mesma permissão): a folha que Compras fazia à mão — um bloco por carregamento, cada filial com o total a pagar do pedido dela (todos os produtos somados), motorista e total embaixo, total geral no fim. Data inicial/final do pedido, abre em hoje, com setas de dia. Só leitura, nada gravado.

**Detalhamento** (23/12/2026, `_detalhamento.html`), embaixo da lista de Acompanhar em Compras em Logística: cada carregamento **da lista filtrada**, na mesma ordem, com os dados da folha de Imprimir Carregamentos em tabelas simples (pedidos por filial × produto com preço; sem litros por motorista, resumo por filial, CNPJ e código do posto, CPF do motorista e CNPJ da transportadora, tirados a pedido do cliente: isso é controle da Logística) e o mesmo sinal da lista: bola, o que mudou por extenso e ✓ Ciente, que vale para os dois lugares. Usa `_montar_folha` da Logística; sem transportadora aparece com "—", não barra.

**Atualizar Compras de Operações** (23/12/2026, `services/compras_da_logistica_service.py`, `migrations/criar_logistica_compras_operacoes.sql`), botão no fim dessa tela: confere o dia do pedido e, no segundo botão, lança em `compras_combustiveis` cada item de carregamento **fechado** (exige também `INFORMAR_MEDICOES`). **A compra diferente do pedido é sobrescrita** (litros, preço, distribuidora, data), enviada pelo botão ou digitada à mão (decisão do cliente); só a filial ajustada em Informar Compras fica. `logistica_compras_operacoes` guarda o que foi enviado e qual compra é de qual pedido. **A Logística grava o posto que recebe e a compra é da filial que compra** (Santana → Paratibe, Pocinhos II → Boqueirão, Coremas I → Ribeira, Bonito II → Mauriti): entra com a do pedido e quem lança ajusta em Compras (decisão do cliente). Não mexe em compra `FECHADA` nem em dia bloqueado, não baixa os litros para menos do já descarregado ou emprestado ("Conferir em Compras"), não exclui (item que saiu do pedido só é avisado); compra digitada de outra distribuidora é outra compra. A gravação confere a assinatura do que a tela mostrou. **Segunda verificação** (`situacao_dos_envios`), a cada abertura e independente do ✓ Ciente: cada pedido enviado leva "✔ gravado em Compras" ou "⚠ diferente da compra enviada", na lista e no Detalhamento, e o dia com diferença abre um aviso vermelho no topo.

**Pedido alterado** (23/12/2026, `migrations/criar_alteracoes_carregamentos.sql`, `services/alteracoes_carregamento_service.py`): a Logística grava em `logistica_carregamentos_alteracoes`, em texto, o que mudou em cada carregamento — cabeçalho, composição, transportadora, fechar/reabrir. Estágio, QR Code e comprovante ficam de fora (têm histórico próprio). **Rota nova que mexa no conteúdo do carregamento chama `fotografar` antes e `registrar` depois, na mesma transação.** Gravações seguidas do mesmo usuário em 30 min viram uma alteração só, salvo se alguém viu o pedido no meio. Abrir a lista em Operações anota a consulta ("👁 visto em") dos pedidos **listados**, por usuário, em `logistica_carregamentos_vistos` — mas **ver não é dar ciência** (decisão do cliente): o pedido alterado fica vermelho ("PEDIDO ALTERADO", detalhe no mouse, bola vermelha na terceira coluna, antes do Estágio) até o usuário clicar em **✓ Ciente**, ao lado da bola (`POST .../<id>/ciente`), e aí volta a verde só para ele. `ciente_ate` guarda até que alteração ele está ciente — a mais recente que a tela mostrava, não a hora do clique —; na primeira vez que vê o pedido, nasce ciente do que já havia. O histórico inteiro aparece dentro do carregamento, aqui e na Logística (`components/alteracoes_carregamento.html`).

## Capacidade de Tanques — vários tanques do mesmo produto (25/11/2026)

**Submenu Cadastrar / Consultar** (`menu_capacidade_tanques`, `migrations/criar_submenu_capacidade_tanques.sql`):
`OPERACOES/MENU_CAPACIDADE_TANQUES` 341, `CADASTRAR_CAPACIDADE_TANQUES` 342 (a tela de edição e os
dois endpoints de gravação), `CONSULTAR_CAPACIDADE_TANQUES` 343 (a mesma grade, só leitura,
`consultar_capacidade_tanques.html`); as duas leem `_capacidade_tanques_por_filial`. A permissão
antiga `CAPACIDADE_TANQUES` **não mostra mais esse botão** — ficou só abrindo Fornecedores de
Combustíveis e Coligadas no menu de configurações. EMP010: Heloísa cadastra e consulta; os dois
Jeffersons (57, 79) só consultam.

Em **Cadastrar Capacidade de Tanques** cada linha (filial × produto) tem o
checkbox **Vários tanques**, que abre ao lado a composição: identificação ("TQ 1") + capacidade
de cada tanque físico. Tabela `capacidade_tanques_multiplos`
(`migrations/criar_capacidade_tanques_multiplos.sql`), uma linha por tanque.

- **Não há flag**: ter linhas é ter vários tanques; o checkbox só reflete isso. Desmarcar
  pergunta e apaga a composição (volta a tanque único).
- `POST /operacoes/configuracoes/capacidade-tanques/multiplos` reescreve a lista inteira numa
  transação; exige **pelo menos dois** tanques e a **soma igual** à capacidade de
  `capacidade_tanques` (recusa no servidor). Mudar a capacidade depois não é barrado — a linha
  mostra "⚠ soma ≠ capacidade".
- **Ainda não é lida por nada** além da própria tela: fica para uma implementação futura. A
  capacidade total continua vindo de `capacidade_tanques`.
- Carga EMP010: Afogados I (14) Gasolina C1 e S10 C5 = 15.000 + 10.000; Ipaumirim (22) Gasolina
  = 2 × 7.500, S10 = 2 × 15.000 (TQ 3 e TQ 4).

## Informar Preço de Compra — setas e histórico (16/12/2026)

`GET /operacoes/precos-compra/informar` (a mesma tela que o botão da Logística abre, `?origem=logistica`). **Setas verdes ← →** do matricial ao lado da data, andando dia a dia (`irParaData`). Embaixo, **Preços dos últimos 3 meses** (`_historico_precos_compra`, `DIAS_HISTORICO_PRECO_COMPRA` = 92): da data escolhida para trás, mais recente primeiro, **só as datas com algum preço > 0** e **só os produtos com algum preço > 0 no período** (zero é campo em branco de Informar, não preço — por isso a Gasolina Especial costuma ficar de fora). Mapa de calor `cor_excel_51` **por coluna** com a escala **invertida** (comprar barato = verde, caro = vermelho, como a linha de Compra da Margem Unitária). A linha da data em tela fica destacada e clicar numa data a abre. Nada gravado.

## Liberar Data de Medição

O seletor de data de **Informar Medições** não é um calendário: é um `<select>` montado por
`datas_medicao_permitidas()`, que oferece **hoje** e, andando para trás, só enquanto o dia for
**domingo ou feriado** — no primeiro dia útil a varredura para. Numa terça-feira, portanto, o
feriado da segunda **já não aparece**, e a medição daquele dia fica sem como ser digitada (foi o
que aconteceu com 07/09/2026 na EMP012, em 09/09).

`operacoes_liberacao_temporaria` (`migrations/criar_tabela_operacoes_liberacao_temporaria.sql`)
devolve uma data avulsa ao seletor por `HORAS_LIBERACAO_MEDICOES` = 4 horas. Tela
`templates/liberacao_medicao.html` em **Operações → Liberar Data de Medição**, atrás de
`BLOQUEAR_MOVIMENTACOES` (quem fecha a data é quem a reabre — sem permissão nova). Endpoints
`GET/POST /operacoes/api/liberacao-medicao` + `DELETE /<id>` (encerrar antes da hora).

- As liberações são **acumulativas** e expiram **por horário na leitura**, sem rotina em
  background. Ler só a última (`ORDER BY ativado_em DESC LIMIT 1`) faria a segunda liberação
  cancelar a primeira em silêncio — foi o bug de `caixas_liberacao_temporaria`.
- `ativado_em` é `timestamp without time zone` gravado pelo `NOW()` do banco, que roda em **UTC**:
  comparar direto com o relógio local daria 3 horas de folga. `_ativado_em_local` converte.
- **Não fura o bloqueio de movimentações.** São duas regras independentes, e a gravação continua
  checando `data_bloqueada`. Ativar sobre data bloqueada é **recusado** (403), apontando para
  Bloquear Movimentações — o que está fechado mora numa tabela só.
- A trava está em `datas_medicao_permitidas`, que é lida tanto pelo GET da tela quanto pelo
  `POST /medicoes/ajax-salvar` (400) — não é só o `<select>`.

## Liberar Descarrego de Empréstimo (Medições)

Botão em **Operações → Medições**, ao lado de Informar/Consultar Medições e Perdas e
Sobras por Motorista (30/11/2026). Resolve um caso diferente do empréstimo de
Operações (`consultar_emprestimos`, abaixo): quando o caminhão programado para uma
filial é desviado e descarregado em outra (ex.: compra de Bonito I descarregada em
Mauriti), a filial de destino não via a compra nos **pendentes** do modal "Lançar /
editar descarrego" de Informar Medições (`api_medicoes_descarregos_pendentes`), que só
listava compras da própria filial, e `api_medicoes_descarregos_salvar` recusava
("A compra não é dessa filial.") mesmo tentando forçar.

- Tabela `emprestimos_medicoes_descarregos` (`migrations/criar_emprestimos_medicoes_descarregos.sql`):
  `id_compra`, `cod_filial_origem` (capturado no momento da liberação), `cod_filial_destino`,
  `data_liberacao`, `status` (`ATIVO`/`CANCELADO`). `quantidade_liberada`. Até 21/12/2026 o
  índice único era só `id_compra` (a compra inteira para **uma** filial); ver Liberação parcial.
- **Isolado de `descarregos_combustiveis`**, assim como `medicoes_descarregos` já é
  (ver seção de Informar Medições/Descarrego): não baixa estoque nem compra, não é o
  mesmo "empréstimo" que `consultar_emprestimos`/`consultar_saldo_emprestimos` reportam
  (aquele é o descarrego físico real, que Operações já sabia mandar pra filial
  diferente da compra). Dois controles de empréstimo, propositalmente separados.
- Permissão nova `LIBERAR_EMPRESTIMOS_MEDICAO` (`migrations/permissao_liberar_emprestimos_medicoes.sql`,
  ordem 535) — **não** é concedida a quem já tem `INFORMAR_MEDICOES`: exige visão de
  mais de uma filial (quem empresta e quem recebe), público diferente do gerente do
  posto. Concedida manualmente a quem decide o empréstimo (ex.: Heloísa, EMP010).
- Tela `GET/POST /medicoes/emprestimos/liberar` (`liberar_emprestimos_medicoes`,
  `templates/liberar_emprestimos_medicoes.html`): escolhe uma compra `ABERTA` com saldo
  das próprias filiais, escolhe a filial de destino (também das próprias filiais) e uma
  data (só informativa) e os litros (ver Liberação parcial). Lista embaixo os empréstimos `ATIVO`s com botão **Cancelar**
  — cancelar é recusado se a filial de destino já tiver lançado algum descarrego em
  `medicoes_descarregos` para aquela compra (exclua lá antes).
- `api_medicoes_descarregos_pendentes` passou a trazer, além das compras da própria
  filial sem empréstimo ativo, as compras **emprestadas para ela** (join em
  `emprestimos_medicoes_descarregos`, `status='ATIVO'`) — e por isso elas **saem** dos
  pendentes da filial de origem. Cada pendente ganhou `emprestimo` (bool) e
  `filial_origem`; o modal de Informar Medições mostra "🔄 Empréstimo de \<filial\>" na
  linha quando `emprestimo` é `true`.
- `api_medicoes_descarregos_salvar` aceita `cod_filial` diferente da compra quando
  existe empréstimo `ATIVO` para essa compra com `cod_filial_destino` igual.
- **Liberação parcial** (21/12/2026, `migrations/emprestimos_medicoes_quantidade_parcial.sql`):
  cada empréstimo tem `quantidade_liberada` (obrigatória, > 0; os 76 antigos receberam
  a quantidade comprada). De uma compra de 10.000 L, 5.000 vão para uma filial e o resto
  fica com a origem — que descarrega ou libera para outra. O índice único passou a ser
  **compra × destino** (`uq_emprestimos_medicoes_descarregos_ativo_destino`): a mesma
  compra pode estar em várias filiais; liberar de novo para o mesmo destino **soma** na
  linha. O que ainda é da origem é `SQL_LIVRE_EMPRESTIMO`: comprado − liberado ativo −
  descarregos de Operações **fora** dos destinos emprestados (o feito no destino já está
  coberto pelo liberado, não sai duas vezes); é o limite da liberação (recusa acima dele,
  com `FOR UPDATE` na compra) e o saldo dos pendentes da origem. O destino vê
  `SQL_SALDO_DESTINO_EMPRESTIMO` (liberado − o que Operações já descarregou nele). A tela
  sugere o disponível inteiro ao escolher a compra e lista Liberado / Falta descarregar.
  Não há como **reduzir** um empréstimo: cancelar (que devolve tudo à origem) e liberar de
  novo — e o cancelamento continua barrado se o destino já lançou descarrego.

## Informar Compras — vários pedidos no mesmo dia

Um posto pode ter **mais de um pedido do mesmo produto no mesmo dia** (caminhões e preços diferentes) — cada pedido é uma linha (`id_compra`), e é a ela que o descarrego se liga. Até 06/10/2026 um índice único `(empresa, data, filial, produto, fornecedor)` + `ON CONFLICT DO UPDATE` fazia o segundo pedido **sobrescrever** o primeiro, calado (Patos C1 e Pocinhos I C5 em 05/10/2026 têm `atualizado_em` diferente de `criado_em` — provável pedido perdido). `migrations/permitir_varios_pedidos_compra_mesmo_dia.sql` derrubou os dois índices únicos (filial e coligada). Agora o INSERT é simples; se já existe pedido do produto para a mesma ponta (filial ou coligada, qualquer fornecedor) na data, a tela pergunta pelo modal global (`confirmarPedidoRepetido`) e o servidor **recusa** o repetido sem `confirmar_repetido=1`. Nada de voltar a usar upsert nessa tabela.

**Status da compra = saldo** (30/10/2026): `ABERTA` enquanto `quantidade_comprada − Σ descarregos > 0`, senão `FECHADA`. Toda gravação que mexe nisso (novo descarrego, exclusão de descarrego, edição da compra) chama `recalcular_status_compra` — a exclusão reabria a compra sem olhar o saldo, e excluir um descarrego repetido deixava "Aberta" uma compra toda descarregada (compra 2858 da EMP012). O descarrego trava a compra (`FOR UPDATE`) e recusa quantidade acima do saldo no servidor; antes um clique duplo gravava duas vezes. Corrigidas só as 3 da EMP012 (`migrations/fechar_compras_descarregadas_emp012.sql`); a EMP010 tem 36 compras na mesma situação, deixadas de propósito — o efeito é só o rótulo, já que o saldo zero não entra no trânsito nem na lista de descarrego. A tela de descarregos não renderizava flash: todo erro dela era calado.

**Descarregos da compra**: na coluna Descarregos de Informar Compras o número é link e abre uma janela com os descarregos daquela compra — data (com dia da semana, link para a Consulta de Descarregos do dia), ponta, quantidade e quando foi lançado (`GET /operacoes/api/compras/<id>/descarregos`). A data do descarrego costuma ser outra que a da compra, e o lançamento outra ainda (`criado_em` é UTC, convertido na resposta) — sem a janela não havia como achá-lo. A janela é componente compartilhado (`templates/components/janela_descarregos_compra.html`), usado em Informar Compras, Consultar Compras e Compras em Trânsito; o endpoint aceita `INFORMAR_MEDICOES` (a permissão de Informar Compras), `CONSULTAR_COMPRAS` ou `CONSULTAR_COMPRAS_TRANSITO`.

**Compras em Trânsito** (`GET /operacoes/compras-combustiveis/transito`, `templates/consultar_compras_transito.html`, `OPERACOES/CONSULTAR_COMPRAS_TRANSITO` 405 — `migrations/permissao_compras_transito.sql`, que também concede a quem tem `CONSULTAR_COMPRAS`): **sem filtro de data** — toda compra com saldo a descarregar (nunca descarregada ou só em parte), da mais antiga para a mais nova, com filtro opcional de filial. Saldo calculado na consulta (comprado − Σ descarregos), **não pelo status**. Colunas: dias desde a compra (vermelho acima de 3), comprado, descarregado (link para a janela, marcado "parcial"), saldo, preço e valor do saldo; resumo por combustível embaixo. Coligada aparece em roxo, fora dos totais. Nada gravado.

## Menu de Perdas e Sobras (26/12/2026)

O botão Perdas e Sobras do menu de Operações abre um submenu (`menu_perdas_sobras`, `/operacoes/perdas-sobras/menu`) com **Consultar Perdas e Sobras** (`consultar_perdas_sobras`, mesma URL). O botão e o submenu abrem com a permissão de qualquer opção de dentro (`CONSULTAR_PERDAS_SOBRAS`, `AUDITAR_DESCARREGOS`, `AUDITAR_MEDICOES`) — opção nova entra nos dois lugares.

**Auditar Descarregos** (`/operacoes/perdas-sobras/auditar-descarregos`, `AUDITAR_DESCARREGOS` 481, concedida aos gerentes `medicoesNN` da EMP010 por `migrations/conceder_auditar_descarregos_gerentes_lucena.sql`, re-executável, e à Heloísa e aos dois Jeffersons, em todas as filiais (`conceder_auditar_descarregos_heloisa_jeffersons.sql`); cada um só vê as suas filiais de `usuarios_filiais` — medicoes12 tem 12 e 13, medicoes25 tem 25 e 27 —, e as notas não dizem o nome de filial que o usuário não acessa; `services/auditoria_descarregos_service.py`): descarrego que o gerente informou na medição × o que Operações lançou, por posto × produto × dia. Gerente = `medicoes.quantidade_descarregada`, com **data = `data_medicao` − 1** (a medição da manhã traz o descarrego da véspera; a coluna é a soma de `medicoes_descarregos` e existe antes dela). Operações = `descarregos_combustiveis`, venda extra no posto da venda, coligada de fora. Compara o **total do dia**, não compra a compra (com dois pedidos do mesmo produto o gerente às vezes escolhe o outro). Diferença = gerente − Operações; situações: quantidade diferente, Operações não lançou, Gerente não informou. Nas ausências e diferenças acima de 10%, diz onde o outro lado lançou a mesma compra (outro dia, posto ou coligada). Mês com setas, filial, Todos os descarregos / Resumo por filial, "Só com diferença" marcado por padrão; "Falta informação do gerente" / "de Operações" (`falta=gerente|operacoes`, um exclui o outro); embaixo, Data inicial / Data final sugeridas com o mês, que só valem com `periodo=1` (setas andam as duas um dia; "Voltar ao mês"). Vai até ontem. Nada gravado. Na EMP012 o histórico antes de 12/2026 é ruim: o gerente ora digitava no próprio dia, ora na véspera.

## Coligadas

Empresas do grupo econômico da família que **não são do grupo** a ponto de
controlarmos estoque, falta e perda delas. Elas compram e descarregam
combustível junto conosco — comprar pela coligada e descarregar aqui (fico
devendo a ela) e o contrário.

`operacoes_coligadas` (`migrations/criar_coligadas_operacoes.sql`), cadastro
em **Operações → Configurações → Coligadas** (`CONFIGURACOES`), serviço em
`services/coligadas_service.py`.

> **Não há parâmetro "trabalha com coligadas".** Empresa com coligada ativa
> cadastrada trabalha com coligadas — `empresa_tem_coligadas()`, cacheado em `g`.
> Um flag à parte seria a mesma verdade em dois lugares, divergindo da tabela
> na primeira manutenção.

**A ponta da compra e a ponta do descarrego passam a ser "filial nossa OU
coligada"**: coluna `id_coligada` nula em `compras_combustiveis` e em
`descarregos_combustiveis`, com CHECK de que exatamente uma das duas está
preenchida (`cod_filial` deixou de ser NOT NULL nas duas). A tela manda a ponta
como texto `F:<cod_filial>` / `C:<id_coligada>`, lido por `parte_do_form()`.

| Caso | Compra | Descarrego |
|---|---|---|
| normal | filial | mesma filial |
| empréstimo interno (já existia) | filial A | filial B |
| compro pela coligada, descarrego aqui | coligada | filial |
| compro por mim, descarrego na coligada | filial | coligada |
| vendo direto da carga (venda extra) | filial | **venda extra** (ver abaixo) |

**O pedido de compra continua obrigatório**, inclusive o da coligada: é ele que
carrega quantidade, preço e fornecedor, e é dele que sai o saldo a descarregar.
Descarrego de coligada sem pedido precisaria de campos próprios de
quantidade/preço e viraria um segundo caminho de gravação.

> O índice único de compras não enxerga a linha de coligada (`cod_filial` nulo,
> e NULL não conflita) — a coligada tem o seu próprio índice parcial, e o
> `ON CONFLICT` do insert escolhe o alvo conforme a ponta.

**Coligada não encosta em estoque, medição, perda nem sobra.** Isso é feito com
`cod_filial IS NOT NULL` / `cod_filial_descarga IS NOT NULL` nas CTEs de
`services/estoques_service.py` (compras do dia, trânsito, descarregos, último
preço de compra), em Perdas e Sobras e nos dois resumos por filial — que são
grades de filial e explodiriam num `int(None)`.

**Nas consultas de Compras e de Descarregos a linha aparece, em roxo e
sinalizada, mas fica fora dos totais** (`if c["id_coligada"]: continue`): o
combustível dela não é nosso. Quem enxerga alguma filial enxerga as coligadas
(`OR cc.id_coligada IS NOT NULL` no filtro do não-superusuário).

**Empréstimos**: `consultar_emprestimos` e `consultar_saldo_emprestimos` pareavam
`(cod_filial, cod_filial)`. A ponta virou **chave de texto** (`'F:4'`, `'C:2'`),
com os nomes resolvidos numa CTE `nomes` — é o que faz o mesmo SQL fechar saldo
entre filial×filial *e* filial×coligada. O comparativo de pontas diferentes é
`IS DISTINCT FROM` nos dois campos, não `<>` em `cod_filial` (que some com NULL).
Devolução é a operação inversa, sem nada novo: compra na filial, descarrego na
coligada.

**Filtro de Consultar Empréstimos** (21/12/2026, `consultar_emprestimos`,
`templates/consultar_emprestimos.html`): mês/ano com as setas verdes ← → (mês a
mês, o ano acompanha; mantêm a filial e saem do período) e o ano virou `<select>`
(do primeiro ano com descarrego até o atual, mais o ano a que a seta chegou).
Embaixo, **Data inicial / Data final**, preenchidas com o mês. Mudar a inicial
copia para a final (um dia só) e já filtra; mudar a final filtra o período entre
as duas — `periodo=1&de=&ate=` na URL, sem `periodo=1` as datas são ignoradas,
invertidas são trocadas, teto de 400 dias. Com período valendo, o mês/ano fica
apagado; mexer no mês/ano, nas setas ou em "Voltar ao mês" volta ao mês. O JS só
filtra com ano entre 2000 e 2100 (digitando o ano o campo passa por 0002, 0020…).
Consultar Saldo de Empréstimos não tem data (é o saldo acumulado) e não mudou.

### Descarrego para Venda Extra (20/11/2026)

Terceira ponta do descarrego, ao lado da filial e da coligada: o combustível de
uma **venda extra** (Vendas → Informar Vendas Extras) sai de uma compra sem
passar pelo tanque. Antes a única baixa possível era um descarrego para
coligada, que virava empréstimo. `migrations/descarrego_para_venda_extra.sql`:
coluna `id_venda_extra` em `descarregos_combustiveis` (FK para
`vendas_diarias.id`, sem CASCADE), `ck_descarregos_parte` passou a
`num_nonnulls(cod_filial_descarga, id_coligada, id_venda_extra) = 1` e
`uq_descarregos_venda_extra` (único parcial) — uma venda extra, um descarrego.
O vínculo mora **no descarrego**, como `id_coligada`: `vendas_diarias` é a
tabela grande das importações, e a FK impede apagar a venda que baixou uma
compra. Serviço: `services/vendas_extras_service.py`.

- A opção **"Venda Extra…"** só aparece no destino quando há venda extra sem
  descarrego nos postos do usuário. Ela abre uma janela com as vendas (data,
  posto, produto, quantidade, observação); só se escolhe a do **mesmo produto
  da compra** e da **mesma data da tela** (as outras mostram o link para a data
  delas). A tela manda `V:<id>` em `parte_descarga` e trava a quantidade.
- **Trava no servidor** (`informar_descarregos_combustiveis`, com `FOR UPDATE`
  na compra e na venda): venda inexistente ou não-extra, já ligada, de posto que
  o usuário não acessa, produto ≠ combustível da compra (pela mesma regra de
  palavra-chave, `cod_produto_das_vendas`, que saiu de `vendas_routes.py` para
  `services/vendas_produtos.py`), quantidade ≠ a da venda ou **data ≠ a da
  venda** — tudo recusado. Saldo da compra e `recalcular_status_compra` como
  em qualquer descarrego.
- **Não é empréstimo**: `consultar_emprestimos` e `consultar_saldo_emprestimos`
  têm `d.id_venda_extra IS NULL` (sem isso a compra na filial × descarrego sem
  filial nem coligada entraria pelo `IS DISTINCT FROM`). O Resumo de
  Descarregos (descarga física no tanque) continua só com filial.
- **Estoque**: sai do trânsito (o trânsito subtrai todo descarrego da compra) e
  **conta como entrada no posto da venda** no CTE `descarregos` de
  `linhas_estoque` e de Perdas e Sobras (`COALESCE(cod_filial_descarga,
  ve.cod_filial)`). Motivo: a venda extra já sai do tanque desse posto como
  qualquer venda; sem a entrada, o dia fecharia com sobra do tamanho da carga
  (posto 9, relatório de 18/11/2026: sobra de 14.933 L de S10 → 384 L depois do
  vínculo). Entra e sai no mesmo dia — por isso a data tem que ser a mesma, senão
  seria sobra num dia e perda no outro. Coligada continua fora.
- Aparece em verde ("Venda extra: data · posto") em Informar e Consultar
  Descarregos e na janela de descarregos da compra (`tipo` no JSON). Consultar
  com filtro de posto mostra o descarrego no posto da venda.
- Caso real: o descarrego 3687 (14.550 L da compra 3194 para a coligada
  "Posto de Terceiros", só para dar baixa) foi trocado em 20/11/2026 pelo
  3688, ligado à venda extra 1052659 (SJ Piranhas, 17/11). Compra 3194 fechada.

## Consulta de Estoques

A consulta grande saiu da rota para `services/estoques_service.py` (`linhas_estoque`, `totais_estoque_rs`): a importação em Saldos usa a **mesma** função, para os números não divergirem com o tempo. O cursor precisa ser `RealDictCursor`.

**Filtro de área** (02/12/2026): seletor "Todas as áreas" + as áreas ativas com algum posto que o usuário enxerga (some com uma área só). Fica na URL (`area`), então as setas de data e o Filtrar a mantêm; recorte no servidor, dentro das filiais do usuário, e totais e Excel saem só da área. Área inválida na URL volta para todas.

**Preço por litro** (Estoque Atual R$, Trânsito R$ e Perda/Sobra R$; Compras R$ é o `valor_comprado` da própria compra), o primeiro que existir e for **> 0**:

1. última compra **feita pela** filial (`ultima_compra`)
2. última compra **descarregada na** filial, de qualquer posto (`ultimo_descarrego`) — posto novo cuja carga foi comprada por outro (Goiana, filial 24 da EMP010, abastecida por compras do Bonito I)
3. tabela de Informar Preço de Compra (`preco_data`), que é da empresa, não da filial
4. última compra da empresa (`ultima_compra_empresa`)

**Zero não é preço em nenhum passo.** Campo em branco em Informar Preço de Compra grava 0, e até 31/10/2026 o passo da tabela aceitava esse zero e parava a cadeia ali: a Goiana saía com Gasolina e Etanol zerados em R$.

**Perda/sobra zerada na 1ª medição de posto novo** (06/12/2026): posto recém-implantado não tem medição do dia anterior, e `COALESCE(ma.medicao_anterior, 0)` tratava isso como "medição anterior = 0", gerando uma perda/sobra gigante e falsa no primeiro dia. Agora `perda_sobra_rs`/`perda_sobra` só é calculada quando existe mesmo uma medição anterior (`ma.medicao_anterior IS NOT NULL`); sem ela, zera. Corrigido nos três lugares que calculam perda/sobra: `linhas_estoque` (`services/estoques_service.py`, usado por Consulta de Estoques e pela importação em Saldos), e as duas consultas próprias de Perdas e Sobras em `routes/operacoes_routes.py` (visão mês e visão ano — não reaproveitam `estoques_service.py`). Confirmado na rede Lucena (EMP010) com Ribeira, Paratibe e Boqueirão, postos novos de novembro/2026.

**Incluir hoje em Perdas e Sobras** (18/12/2026): o checkbox **Incluir hoje (dd/mm)** traz também o dia corrente, nas visões mês, ano e nos blocos. **Vem marcado por padrão** desde 22/12/2026 (pedido do cliente); desmarcado, a tela vai até ontem (`incluir_hoje=0` na URL, mantido pelas setas e pelo Limpar — o formulário manda um `0` escondido antes do checkbox).

**Combustível e posto também à direita** (22/12/2026): na visão mês, com mais de 14 dias na tela, a grade repete o Produto numa coluna depois do Saldo, em cinza claro e alinhado à direita (`rotulo_direita`); o nome do posto aparece ali só uma vez, na faixa da filial.

**Dia sem medição fica sem cálculo em Perdas e Sobras** (18/12/2026): nas visões mês e ano, `WHEN mat.quantidade_medida IS NULL THEN 0` — antes o `COALESCE(..., 0)` tratava tanque não medido como vazio e contava o estoque inteiro como perda (EMP012: −21.981 L em 08/2026 e −37.442 L em 10/2026, 8 tanques-dia). O dia seguinte já saía zerado por não ter medição anterior, então a perda falsa nunca se desfazia. **A Consulta de Estoques (`linhas_estoque` e a rota) ainda tem essa conta**; na importação em Saldos a trava `tanques_sem_medicao` já barra o caso.

**Venda que o WebPostos lançou no dia errado** (18/12/2026, `services/compensacao_vendas_service.py`, só em Perdas e Sobras): a gasolina comum de SJ Bonfim veio zerada em 30/11 e dobrada em 01/12, o que dava −2.784 L na medição de 01/12 (novembro) e +2.838,84 na de 02/12 (dezembro). Quando a venda do WebPostos difere da informada pelo posto (`medicoes.quantidade_vendida`, gravada na medição da manhã seguinte) em mais de 100 L, a **soma de dois dias seguidos** bate (5 L ou 0,5%) e a perda/sobra dos dois dias diminui, vale a divisão do posto, com a soma do WebPostos mantida. Vale nas visões mês, ano e blocos; a célula ganha contorno azul e ⇄, com os números no hover. Nada gravado: `vendas_diarias`, metas e prêmios não mudam. Consulta de Estoques e a importação em Saldos não usam a regra.

**Medição repetida** (18/12/2026, mesmo serviço e mesma marca ⇄): a Ribeira digitou em 17/12 as medições do dia 15 (gasolina comum 3.374, S10 4.042), o que dava +1.210,16 e −1.226,72 na gasolina. Quando a medição é **exatamente** a de dois dias antes, a diferença passa de 100 L e o dia seguinte desfaz pelo menos 90% dela, o dia repetido fica zerado e o resto vai para o dia seguinte. A medição gravada não muda.

**Medição fora da linha** (21/12/2026, mesmo serviço e mesma marca ⇄, `DIFERENCA_MINIMA_MEDICAO_FORA` = 500): Paratibe digitou hoje a medição de domingo (20/12) da gasolina comum como 10.021 L, quando o tanque devia ter ~11.521 — −1.500,29 no dia 20 e +1.474,30 no 21; não repete nenhuma medição, então a regra anterior não pegava. Quando a diferença do dia passa de **500 L** e o dia seguinte desfaz pelo menos 90% dela, o dia fica zerado e o resto vai para o dia seguinte. O limite é alto de propósito, para não alisar a oscilação comum de horário de medição (100 a 300 L). Em 01–21/12/2026 a regra pegou, além de Paratibe, Pocinhos I gasolina 06/12, Ipaumirim S10 11/12, Afogados I etanol 12/12 e Boqueirão S500 18/12; o saldo do período não muda (−173,78). Sem "Incluir hoje", o par que termina hoje fica com o dia de ontem zerado e a outra ponta fora da tela.

**Filtro por saldo em Perdas e Sobras** (06/12/2026): na tela (`templates/consultar_perdas_sobras.html`), seletor "Mostrar" (Todos / Só positivos / Só negativos) + dois campos numéricos, limite positivo e limite negativo — "negativos" e limite -100 mostra só saldo **menor que** -100 (perda maior que 100 em módulo); "positivos" e limite 100 mostra só saldo **maior que** 100; com "todos" os dois limites valem em OU. Filial e totais (`Total das Perdas`, `Total das Sobras`, `Saldo` = soma das duas) recalculam só com as linhas que passam no filtro; os parâmetros (`filtro_tipo`, `limite_positivo`, `limite_negativo`) ficam na URL, então a navegação por mês/ano os mantém. Os três cartões de total ficam lado a lado, largura fixa (~150px cada), não esticam a tela.

**Período por datas em Perdas e Sobras** (06/12/2026, só na visão Mês): embaixo de Mês/Ano, Data inicial e Data final já preenchidas com o mês escolhido e o "a partir do dia" (dezembro a partir do 2 → 02/12 a 01/01). Mexer numa data apaga visualmente o mês/ano e passa a valer o período (`periodo=1&de=&ate=`) — dá para emendar meses (03/11 a 31/12). Sem `periodo=1` as datas da URL são ignoradas; trocar mês/ano/dia de início, as setas ou o **Limpar** voltam ao mês. Datas invertidas são trocadas; teto de 400 dias. **As colunas da visão mês passaram a ser a data, não o dia do mês** (`dias` é chaveado por `date`): num período que cruza meses o dia 5/11 e o 5/12 somariam na mesma coluna. O cabeçalho mostra `dd/mm` quando o período cruza meses. Conferido: 03/11–02/12 (−3.255,26) + 03/12–05/12 (218,45) = 03/11–05/12 (−3.036,81).

**Exibição "Perdas e Sobras"** (11/12/2026): ao lado de Mês/Ano, o seletor Exibição troca a grade por **dois blocos lado a lado** — PERDAS e SOBRAS —, uma linha por filial × produto só com o **saldo** do período, do maior para o menor (a maior perda em módulo primeiro), posição (#) e total de cada bloco. Mapa de calor **próprio de cada bloco**, num tom só (vermelho nas perdas, verde nas sobras: a maior no tom mais forte, as pequenas clareando), não o `cor_excel_51` — nele uma perda pequena sairia verde. Respeita período, filiais e o filtro de saldo; `exibicao=blocos` fica na URL. Saldo que arredonda a zero não entra. Nada gravado. Conferido em 27/11–10/12/2026: −5.525,33 e 5.566,58, iguais aos cartões.

**Seletor "A partir do dia"** abre no **dia 1** desde 21/12/2026 (pedido do cliente; antes era o 2, por a medição de um dia fechar o anterior). Não é mais limitado a 10: o máximo vem de `monthrange(ano, mes)[1]` (import de `calendar`), então cobre o mês inteiro (até 28/29/30/31 conforme o mês escolhido).

**Auditar Medições** (29/12/2026, `/operacoes/perdas-sobras/auditar-medicoes`, `AUDITAR_MEDICOES` 482, concedida só à Heloísa na EMP010 (`conceder_auditar_medicoes_heloisa.sql`); `services/auditoria_medicoes_service.py`): um dia por vez (setas verdes; abre em ontem), tanque a tanque, diz se a medição está errada. Esperado = medição da véspera + descarregos − vendas da véspera, a conta de Perdas e Sobras. **Só confere quando as vendas da véspera já subiram** (regra do cliente), importadas com o dia encerrado; as filiais sem vendas ficam num aviso. Limite por tanque: 4 × a mediana das diferenças dos 60 dias anteriores, entre 200 e 500 L. Acima dele: fecha com a venda ou o descarrego informados pelo posto → certa, conferir o lançamento; só desfaz a diferença da véspera → certa, a da véspera é que estava errada; o dia seguinte desfaz → **Errada**; o dia seguinte confirma → certa, mas há diferença de verdade; sem dia seguinte → **Suspeita**. Também Errada sem o dia seguinte: repete a medição de um dos dois dias anteriores, trocada com outro tanque do posto, ou 5% acima da capacidade. Constantes no topo do serviço. "Só o que pede atenção" vem marcado. Nada gravado; não muda as compensações de Perdas e Sobras.

## Aferições de Bicos (26/10/2026)

Botão **Aferições** no menu de Operações, atrás de `INFORMAR_AFERICOES` (500) /
`CONSULTAR_AFERICOES` (510) — menu próprio (`templates/menu_afericoes.html`,
`GET /operacoes/afericoes/menu`) que abre com `OPERACOES/MENU_AFERICOES` (495,
`migrations/permissao_menu_afericoes.sql`, 10/11/2026 — antes não havia "Aferições" para
marcar na tela de acessos) **ou** com qualquer uma das duas, mesmo princípio de
`MENU_ABASTECIMENTOS`. A migration deu o menu a quem já tinha uma das duas.

**Concedida na EMP010 (Lucena)** em `migrations/conceder_acesso_afericoes_medicoes_lucena.sql`
(26/10/2026): todo usuário que já tinha `INFORMAR_MEDICOES`/`CONSULTAR_MEDICOES`
ativo e e-mail `medicoesNN@lucena.com.br` (um chefe de pista por posto, restrito
à sua única filial ativa em `usuarios_filiais` — isso não muda) ganhou as duas
opções de Aferições junto, e a gerente Heloísa também. A migration é
re-executável (copia de quem já tem a permissão espelho, `ON CONFLICT DO UPDATE
SET ativo = TRUE`) — rodar de novo depois de criar um `medicoesNN` novo propaga
sozinho. Nas demais empresas (EMP011, EMP012...) ninguém tem acesso ainda.

O posto escoa 20 litros num balde e compara com o que o bico indicou (tolerância
combinada: ±100 ml), filmando o teste. `templates/informar_afericoes.html`
(`GET/POST /operacoes/afericoes/informar`) grava em `afericoes`
(`migrations/criar_tabela_afericoes.sql`, RLS habilitado): filial, combustível
(mesmo cadastro de `combustiveis`/`capacidade_tanques` de Medições), data, hora
e diferença em ml (pode ser negativa). `normal`/"fora do padrão" **não é
coluna** — calculado na consulta (`abs(diferenca_ml) <= 100`), convenção do
projeto de nunca persistir o que é derivado.

**Bico voltou** (`migrations/voltar_bico_remover_numero_ordem_afericoes.sql`,
30/10/2026) — passou por três formatos no mesmo fim de semana:
1. Original: `numero_bico` (texto livre, já que não existe cadastro de
   bicos/bombas) e `observacao`.
2. 29/10/2026 (`migrations/remover_bico_adicionar_numero_ordem_afericoes.sql`):
   cliente pediu pra tirar os dois; no lugar do bico, `numero_ordem` (contador
   sequencial que reiniciava a cada dia, por `(cod_empresa, cod_filial)`,
   calculado no INSERT).
3. 30/10/2026: cliente testou e decidiu voltar ao bico — `numero_bico`
   (texto livre, **digitado no formulário**, igual ao original) substitui de
   novo o `numero_ordem`, que foi removido. `observacao` **não voltou**.
   Os registros feitos na janela 2 (só com `numero_ordem`) não têm bico
   gravado — ficaram com `numero_bico = ''`, usuário corrige na mão se
   precisar.

**Campo `numero_bomba`** (`migrations/adicionar_numero_bomba_afericoes.sql`
+ `migrations/numero_bomba_virar_inteiro_afericoes.sql`, 30/10/2026) — cada
bomba tem vários bicos (bomba 1/bico 1, bomba 1/bico 2, bomba 2/bico 1...),
e só o bico era registrado. Ao contrário do bico (texto livre, sem cadastro
de bicos/bombas), a bomba **é numérica** — `integer`, `<input type="number">`
no formulário. Coluna é nullable (não `NOT NULL` como o resto): os poucos
registros feitos na janela em que o campo ainda era texto livre não tinham
como converter pra número e ficaram com `numero_bomba = NULL` — os
templates tratam isso (`if ... is not none else ""`) pra não imprimir
"None" na tela. Aparece antes do Bico em Informar e Consultar.

**Campo `modo`** (`migrations/adicionar_modo_afericoes.sql`, 29/10/2026): como
os 20 litros foram aplicados no teste — `'alta'`/`'baixa'` (vazão) ou
`'digitado'` (não escoou de verdade, valor digitado, velocidade normal).
`<select>` fixo de 3 opções (`MODOS_AFERICAO_OPCOES` em `operacoes_routes.py`,
mesma lista valida o POST e preenche o `<select>` do template — evita os dois
ficarem fora de sincronia). Aparece em Informar (coluna entre Bico e
Diferença) e em Consultar, mesma posição.

**Cada linha é um evento, não um estado por dia** — ao contrário de Medições,
não há upsert por (filial, produto, bico, data): o mesmo bico pode ser aferido
mais de uma vez no mesmo dia, e o período entre aferições (semanal, quinzenal,
mensal) é decisão do posto, não travada em código.

**Uma aferição pode ter vários arquivos** (`afericoes_arquivos`,
`migrations/criar_tabela_afericoes_arquivos.sql`, `ON DELETE CASCADE` de
`afericoes`) — vídeo de baixa, vídeo de alta, vídeo da aferição digitada **e**
fotos dos marcadores, sem limite de quantidade nem de mistura vídeo/imagem
(`<input type="file" name="arquivos" multiple>`, `request.files.getlist`).
`afericoes.arquivo_video` **não existe mais** (coluna única, substituída por
essa tabela filha antes de haver aferição real cadastrada — não houve o que
migrar). Cada arquivo enviado é classificado em `tipo` (`'video'` ou
`'imagem'`) por extensão, `_tipo_arquivo_afericao` — vídeo: mp4, mov, m4v,
webm, avi, mkv, 3gp; imagem: jpg, jpeg, png, webp, heic, heif — rejeitando o
POST inteiro se algum arquivo não bater com nenhuma das duas listas.

**Retenção mudou de "apagar a aferição" pra "apagar só o arquivo"**
(30/10/2026) — o registro da aferição (linha em `afericoes`) agora **fica
guardado pra sempre**; só os vídeos/fotos das datas mais antigas são
apagados, pra não acumular armazenamento no Storage indefinidamente. A cada
novo envio, `_apagar_arquivos_afericoes_antigas` olha as datas distintas de
`(cod_empresa, cod_filial)`, mantém os arquivos das 2 datas mais recentes e,
do resto, apaga as linhas de `afericoes_arquivos` (não mais a linha de
`afericoes`) e, **depois do commit** (para não apagar arquivo de uma
gravação que acabou sendo revertida), cada arquivo no Storage. A aferição
continua existindo e aparecendo na Consulta, só sem botão de arquivo.

A lista "Aferições já registradas nesta filial" que ficava embaixo de Informar
saiu em 10/12/2026 (pedido do cliente): o que já foi feito no ciclo aparece na
grade de bicos, e o histórico fica na Consulta.

**Vídeo/imagem no Supabase Storage**, bucket próprio `afericoes` (público,
mesmo padrão do bucket `certificados`). `services/supabase_storage.py` deixou
de ser fixo num bucket só — `upload_arquivo`/`url_publica`/`deletar_arquivo`/
`garantir_bucket` agora recebem `bucket` opcional (default `certificados`,
mantendo as chamadas existentes de Treinamentos) — e o content-type passou a
sair de `mimetypes.guess_type` em vez do antigo `if extensao == ".png"`, que só
cobria imagem.

**Vídeos são recomprimidos no servidor antes do upload** (`services/video.py`,
`preparar_video_para_upload`, 27/10/2026) — celular grava em resolução bem
maior do que o necessário pra conferir a aferição, e o Storage recusa objeto
acima do limite do projeto (`413 EntityTooLarge`). Reduz pra no máximo
1280×720 (`scale=...force_original_aspect_ratio=decrease:force_divisible_by=2`,
crf 28, h264/aac, timeout de 5 min); fotos não passam por isso. Usa o binário
de ffmpeg **empacotado pelo pacote `imageio-ffmpeg`** (`requirements.txt`,
`imageio_ffmpeg.get_ffmpeg_exe()`) em vez de um ffmpeg do sistema operacional —
o MATRX roda no Render como Web Service **nativo** (sem Dockerfile), que não dá
acesso de root pra instalar pacote de sistema (`apt-get`) no build; o
`imageio-ffmpeg` resolve isso só com `pip install`.

**Dois incidentes de produção no dia em que isso foi implementado, os dois no
Render (Web Service nativo, instância pequena de RAM):**
1. A primeira versão resolvia o binário do ffmpeg **na importação do módulo**
   (`services/video.py` é importado por `operacoes_routes.py` no carregamento
   das rotas) — uma falha nessa chamada derrubava o app inteiro (502). Corrigido
   resolvendo sob demanda, com cache e `try/except` (`_ffmpeg_binario()`).
2. A segunda versão lia o vídeo inteiro pra um `bytes` do Python antes de
   comprimir, e a saída do ffmpeg inteira de volta pra outro `bytes` antes do
   upload — um vídeo de poucos minutos já é suficiente pra estourar o limite de
   memória da instância (aconteceu: "exceeded its memory limit", restart
   automático). Corrigido: **nunca carrega o vídeo inteiro em memória** —
   `preparar_video_para_upload` é um context manager que grava o upload direto
   em disco (`FileStorage.save`), roda o ffmpeg jogando stdout/stderr fora (sem
   `capture_output`), e devolve o **caminho** do arquivo final (comprimido ou
   original), não os bytes. `services/supabase_storage.py` (`upload_arquivo`)
   também passou a mandar `data=file_obj` pro `requests` (que transmite em
   pedaços) em vez de `data=file_obj.read()` — vale pra todo upload do
   projeto, não só vídeo de aferição.
3. (27/10/2026, primeiro teste real com upload de vídeo direto no Render —
   os testes anteriores, mesmo achando que eram "produção", eram contra o
   app local) Vídeo de 150MB (celular gravando em alta resolução, provável
   4K) travou o serviço de novo, mesmo já sem carregar bytes em memória:
   dessa vez é o **próprio processo do ffmpeg** (decodificação + buffers de
   paralelismo do libx264) que, sozinho, já é suficiente pra estourar os
   512MB da instância do Render (confirmado no gráfico de Memory do painel:
   pico batendo no limite bem no segundo exato do restart silencioso do
   gunicorn, sem traceback — processo morto pelo OOM killer do SO, não uma
   exceção do Python). Corrigido reduzindo o footprint do próprio ffmpeg:
   `-preset ultrafast` (era `veryfast`) e `-threads 1` /
   `-x264-params threads=1:lookahead_threads=1:rc-lookahead=10` pra travar o
   paralelismo em 1 e cortar o buffer de lookahead. Se vídeos de origem
   ainda maiores (mais que uns 150-200MB / vários minutos em 4K) continuarem
   derrubando o serviço, a próxima opção é aumentar o plano do Render (mais
   RAM), não mexer mais no código do ffmpeg.

**Banda do Render** (18/12/2026): mandar o vídeo do Render ao Supabase conta como
banda de saída, e estourou os 5 GB do plano em dezembro — ~1,9 GB em três envios de
11 e 12/12 sem aferição gravada (dedução: compressão estourou os 5 min, o original foi
enviado e o Storage recusou). Agora `VideoGrandeDemais`: arquivo final acima de
`TAMANHO_MAXIMO_MB` (45) é recusado **antes** de sair do servidor, com aviso para gravar
mais curto ou em 720p; vale para aferição e drenagem. A compressão passou de `ultrafast`
para `superfast` a 15 quadros/s e áudio mono 48k: 4 a 5 vezes menor, mesma CPU, régua do
balde legível. `-threads 1` também **antes** do `-i` (decodificação): 4K caiu de ~450 para
~110 MB de memória. Baixar para 480p não adianta: os celulares já mandam perto disso.

Se o ffmpeg falhar por qualquer motivo (vídeo corrompido, timeout) ou a saída
não ficar menor que o original, sobe o arquivo original sem alteração —
preferível arriscar o 413 de
novo a perder a aferição. Testado ponta a ponta (local e com o binário do
`imageio-ffmpeg`): vídeo 1920×1080 → objeto salvo no Storage saiu 1280×720.

**Tamanho e duração de cada arquivo ficam gravados** (`afericoes_arquivos.
tamanho_bytes`/`duracao_segundos`, `migrations/adicionar_tamanho_duracao_
afericoes_arquivos.sql`, 27/10/2026) — pedido do cliente pra conferir
visualmente, na tela de Consultar, se a compressão no upload está mesmo
reduzindo o vídeo. Calculado no momento do upload, não dá pra recalcular
depois sem baixar o arquivo de novo do Storage: vídeo usa
`os.path.getsize` no arquivo final (comprimido ou original) e a duração sai
do próprio stderr do ffmpeg (`Duration: HH:MM:SS.ss`, regex em
`_duracao_do_log`) — **não existe ffprobe** nesse deploy (o
`imageio-ffmpeg` só empacota o `ffmpeg`), por isso não dá pra usar o jeito
óbvio (`ffprobe -show_entries format=duration`). Imagem usa
`os.path.getsize` no arquivo final, mesmo princípio do vídeo (sem duração,
claro). Os 4 primeiros arquivos (de antes dessa coluna existir) foram
preenchidos manualmente rodando `ffprobe` direto contra a URL pública no
Storage (só precisou uma vez, não é rotina).

**Foto em HEIC/HEIF é convertida pra JPEG no upload** (`services/imagem.py`,
`preparar_imagem_para_upload`, 27/10/2026) — iPhone grava foto nesse formato
por padrão, e ele não renderiza em `<img>` na maioria dos navegadores
(aparece ícone de imagem quebrada); os postos acessam de Windows/Chrome e
Android, não só Safari. Usa `Pillow` + `pillow-heif` (`requirements.txt`,
`pillow_heif.register_heif_opener()`) — mesmo princípio de resiliência do
vídeo: se a conversão falhar por qualquer motivo (HEIC corrompido, suporte
ausente), sobe o arquivo original sem alteração em vez de travar o envio.
Outros formatos (jpg, png, webp) já renderizam em qualquer navegador e
sobem sem conversão. Testado ponta a ponta com uma foto HEIC real de
posto (4284×5712) que tinha ficado quebrada antes dessa correção.

`templates/consultar_afericoes.html` (`GET /operacoes/afericoes/consultar`)
segue o mesmo filtro por filial de Consultar Medições (`usuarios_filiais`) —
quem tem acesso a várias filiais consulta e assiste os arquivos de todas elas,
num modal que alterna entre `<video controls>` e `<img>` conforme o tipo
clicado (não existia player de vídeo no sistema até aqui). A célula
"Arquivos" lista um botão por arquivo da aferição (▶ Vídeo / 🖼 Foto), com o
tamanho (MB) e, pra vídeo, a duração (segundos) logo abaixo do botão; linhas
de aferições antigas (arquivo já apagado pela retenção) simplesmente não têm
nenhum botão nessa célula.

**Aviso vermelho de filiais sem aferição** (04/11/2026), no desenho do aviso de
Consultar Medições. O controle é **por ciclo**, definido por empresa em **Aferições →
Parâmetros de Aferição** (`afericoes_parametros`, `migrations/criar_afericoes_parametros.sql`,
atrás de `OPERACOES/CONFIGURACOES`): dia da semana (segunda a sexta) e frequência (1, 2 ou
3 semanas, ou mês). O ciclo vai do dia parametrizado até a véspera do próximo: com terça
semanal, 03 a 09/11 é um ciclo só, e quem aferiu no dia 4 está em dia. Regras em
`services/afericoes_ciclos_service.py`. Cada ciclo **já começado** do mês escolhido abre um
bloco com as filiais (ativas e com tanque, recortadas pelas do usuário e pelo filtro) sem
aferição dentro dele, mais recente primeiro; o ciclo acende no próprio dia, mesmo sem
ninguém ter aferido, e pertence ao mês em que começa. Ciclo anterior à primeira aferição da
empresa não cobra, senão todo o histórico viraria falta. Em 2 ou 3 semanas, `data_referencia`
diz qual é a semana do ciclo. Empresa sem parâmetro ou mês em branco: sem aviso. EMP010:
terça, semanal.

**Justificativa na Consulta** (10/12/2026): o ciclo marcado como "Aferição não realizada" em Informar
(`afericoes_justificativas`, por filial × ciclo) aparece em Consultar Aferições dentro do bloco da
filial, numa faixa amarela com a caixinha marcada, o ciclo, a justificativa e quem lançou. Mesmo
recorte da lista (ciclo escolhido, mês ou ano, pelo **início** do ciclo); a filial que só justificou,
sem aferição, ganha bloco próprio. A tela agrupa em `blocos` (Python), não mais pela quebra de
filial dentro do loop de `linhas`.

**Resumo por filial dentro do ciclo** (10/12/2026): clicar num ciclo abre primeiro **uma linha por
filial** (`resumo_filiais_do_ciclo`, em `services/afericoes_ciclos_service.py`): situação (Todos os
bicos / Faltou bico / Aferida — sem cadastro de bicos / Não realizada / Pendente), os números dos
bicos aferidos (verde) e dos que faltaram (vermelho), com a bomba no hover, fora do
padrão, a contagem aferidos/cadastrados (penúltima coluna) e a justificativa. Clicando na filial (qualquer uma, `detalhe=<cod_filial>` na URL) abre a **grade bico a
bico** (`grade_bicos`, montada na rota): uma linha por bico do cadastro — aferido em verde, uma linha
por aferição (data, hora, modo, diferença, status, usuário, observação, arquivos); justificado em
amarelo com o motivo; faltando em vermelho, sem mais nada — e, no fim, as aferições de bico fora do
cadastro. Filial sem bico cadastrado lista as aferições como aferidas. "← Voltar às filiais". Os bicos vêm do cadastro **`bombas_bicos`** (Operações → Configurações →
Bombas e Bicos; `numero_bico` inteiro, único por filial na prática). Como o bico da aferição é
**texto livre** ("Bico 01", "05", "7"), casa pelos **dígitos** do texto (`numero_do_bico`); o que não
casa com bico cadastrado aparece como "Fora do cadastro" (SJ Egito, 10/12/2026: 08, 09, Bico 10 contra
6 bicos cadastrados). A lista de ciclos (`_resumo_de_ciclos`, base de `resumo_ciclos` e
`resumo_pendentes_todos`) também **exige todos os bicos** (decisão do cliente, 10/12/2026): filial que
aferiu só parte conta como pendente, "N com bico faltando" abaixo do %, e "(faltou bico)" no hover
dos pendentes — mesmo que tenha justificado, porque a justificativa hoje é da filial inteira. Filial
sem bico cadastrado vale com qualquer aferição.

**Justificativa por bico** (10/12/2026, `afericoes_justificativas_bicos`,
`migrations/criar_afericoes_justificativas_bicos.sql`, única por filial × ciclo × bico). Bico fora do
cadastro é ignorado no servidor (o POST ainda aceita vários bicos de uma vez, `bicos_justificados`
repetido, upsert por bico).

**Informar Aferições por bico** (10/12/2026): escolhidos filial e ciclo, a tela mostra o **cabeçalho do
ciclo** (X de Y bicos aferidos, justificados, selo Ciclo cumprido / justificado / Faltam N, e o checkbox
"Aferição não realizada… (nenhum bico aferido)" — formulário próprio, `formJustificativaGeral`, que
grava a justificativa geral) e a **grade de bicos** do cadastro: um cartão por bico com bomba e
combustível, verde quando aferido no ciclo (última data/hora e diferença, "(Nx)" se repetiu; estado em
vermelho se fora do padrão), amarelo quando justificado, vermelho pendente. **O formulário de aferição
só abre ao clicar no bico**, com combustível (do `bombas_bicos.cod_produto`), bomba e bico preenchidos
— editáveis, por enquanto. Nele, "Este bico não foi aferido neste ciclo" troca os campos pela
justificativa daquele bico (habilita os hidden `nao_realizada`/`alcance_justificativa=bicos`/
`bicos_justificados`). "+ Bico fora do cadastro" abre o formulário vazio, sem justificativa por bico.
Filial sem bico cadastrado (ou empresa sem parâmetro de ciclo) vê o formulário direto, como antes. Os
redirecionamentos da gravação mantêm o `ciclo_inicio`. Na Consulta o bico justificado não conta como falta: aparece em
amarelo ("+ N justif.", motivo no hover) e conta como cumprido em `_resumo_de_ciclos` — mas a filial
só conta como feita se aferiu **pelo menos um** bico (todos justificados um a um sem aferição nenhuma
continua pendente; o caminho para isso é a justificativa geral). Não há tela para apagar
justificativa (nem a geral nem a por bico).

**Filtro de Mês/Ano** (30/10/2026) — como as aferições agora ficam guardadas
pra sempre (só o arquivo é apagado), o volume na Consulta deixou de ser
pequeno e previsível; junto do filtro de filial já existente, `ano` e `mes`
(opcional, vazio = todos os meses do ano) com as mesmas setas `← →` de
navegação do Matricial (`mudarMes`/`mudarAno`, mesmo JS copiado de
`templates/resultado_mb.html`) — `mes` muda o mês e vira o ano na virada de
dezembro/janeiro, `ano` só soma/subtrai 1. **Entrada na tela sem nenhum
filtro na URL** (não tem `ano` no `request.args` — primeiro acesso, ou
clicou em "Limpar") sugere o **último mês com aferição registrada**
(`SELECT data_afericao ... ORDER BY data_afericao DESC LIMIT 1`, pelas
filiais que o usuário pode consultar), não o mês atual nem "todos" — sem
dado nenhum, cai no mês/ano atuais. Qualquer filtro explícito (o `<form>`
sempre envia `ano`) é respeitado à risca, inclusive mês em branco pra ver
o ano inteiro.

## Drenagem de Tanques (10/11/2026)

Botão **roxo** "Drenagem de Tanques" no menu de Operações, ao lado de Aferições, abrindo um menu
próprio (`templates/menu_drenagens.html`, `GET /operacoes/drenagens/menu`) com Informar e Consultar.
Permissões `OPERACOES/MENU_DRENAGENS` 515, `INFORMAR_DRENAGENS` 520, `CONSULTAR_DRENAGENS` 525
(`migrations/criar_drenagens_tanques.sql`). O menu
abre com qualquer uma das três (mesmo princípio de Aferições). Código em `routes/operacoes_routes.py`,
seção "DRENAGEM DE TANQUES".

**Concedida na EMP010** (`migrations/conceder_acesso_drenagens_lucena.sql`, re-executável): as três
opções para os chefes de pista `medicoesNN@lucena.com.br` (cada um preso à sua filial NN em
`usuarios_filiais` — é daí que sai o posto, não da permissão), Heloísa e Jefferson Rangel (todos os
postos). 26 usuários. Nas outras empresas, ninguém.

Transcreve a folha em papel "Dados da drenagem do fundo de tanques de óleo diesel" (Resolução ANP
968/2024, art. 21): uma folha = um posto + data/hora + responsável, com **até 5 colunas de tanque**
(`MAX_TANQUES_DRENAGEM`). Três tabelas, RLS habilitado:

| | |
|---|---|
| `drenagens` | a folha: filial, data, hora, `responsavel` (nome), usuário que registrou |
| `drenagens_tanques` | cada coluna: tanque ("TQ 3", texto livre em maiúsculas), produto, capacidade, água no medidor (mm), aspecto, cor, volume da amostra (L), presença de água (S/N), volume de água drenado (L) |
| `drenagens_arquivos` | fotos/vídeos, com `capturado_em` (quando a foto foi tirada) |

- **RG e assinatura não são guardados** (decisão do cliente), nem o CNPJ: o posto é a filial.
- **Produto só diesel que o posto tem em tanque** (`_diesel_da_filial`: `capacidade_tanques` > 0 e
  descrição com DIESEL/S10/S500 em `combustiveis`) — a trava vale no POST, não só no `<select>`.
  A capacidade cadastrada é **sugestão** ao escolher o produto (o posto pode ter dois tanques do
  mesmo diesel), editável.
- Volumes em **litros** (1.000 ml = 1). Campo numérico inválido é recusado — `_numero_ou_none` tem
  validação própria porque `parse_valor_br` devolve **0 para texto inválido** ("abc" virava zero calado).
- Tanque repetido na mesma folha, data futura e drenagem sem nenhum arquivo são recusados.
- **"Com água"** na consulta = presença marcada **ou** volume drenado > 0 **ou** água no medidor > 0
  ("Indício" quando só os números acusam). Calculado na consulta, nunca gravado.
- **Foto reduzida e carimbada** (`preparar_foto_reduzida` em `services/imagem.py`): lado maior
  ≤ 1600 px, JPEG 80, rotação do EXIF corrigida e faixa no rodapé com **data/hora em que a foto foi
  tirada** + posto. A data vem do EXIF; sem EXIF, do `lastModified` que a tela manda em
  `datas_arquivos` (lista na ordem em que o navegador envia os arquivos — numa foto tirada na hora
  é o instante da captura). Falhou a conversão, sobe o original. Foto de teste 4000×3000: 189 KB → 21 KB.
  Vídeo passa pelo mesmo `preparar_video_para_upload` das aferições. Bucket `drenagens`.
- **Cada escolha de arquivo vira o seu próprio `<input>`** (`arquivoEscolhido` clona o input vazio):
  "Tirar foto" duas vezes junta as duas fotos. Em Informar Aferições a segunda substitui a primeira.
- **Retenção**: a drenagem fica para sempre; fotos/vídeos de drenagens com mais de **6 meses**
  (`MESES_RETENCAO_ARQUIVOS_DRENAGEM`) são apagados a cada novo envio (`_apagar_arquivos_drenagens_antigas`,
  da empresa inteira), do banco na transação e do Storage depois do commit.
- Consulta: filtro posto + mês/ano com as setas do matricial (sem filtro na URL abre no último mês
  com drenagem), um bloco por posto e **um cartão por drenagem**: cabeçalho com data/hora,
  responsável, quem registrou e selo de água; a folha no desenho do papel (campos nas linhas,
  tanques nas colunas — não fica larga, são no máximo 5) e, ao lado, **miniaturas das fotos** que
  ampliam num clique (Esc fecha, link "tamanho real"). Cartão com água tem a borda vermelha e a
  célula que acusou água em vermelho. A primeira versão era uma linha por tanque com 14 colunas e
  cortava os campos à direita.
- Não há editar/excluir drenagem (como em Aferições).
- **Aviso de postos sem drenagem, por ciclo** (10/11/2026), o mesmo controle das Aferições:
  `drenagens_parametros` (`migrations/criar_drenagens_parametros.sql`, dia da semana + frequência
  por empresa; EMP010 = terça, semanal — o cliente não tinha certeza se é terça ou quarta, ajustar
  em **Drenagem de Tanques → Parâmetros de Drenagem**, atrás de `CONFIGURACOES`). Drenar em
  qualquer dia do ciclo cumpre o ciclo. Em Consultar, um bloco vermelho por ciclo já começado do
  mês com os postos **com tanque de diesel** que não drenaram; só cobra a partir da primeira
  drenagem da empresa. Em Informar, o posto escolhido mostra "já drenou neste ciclo" (verde) ou
  "drenagem pendente" (vermelho). O serviço de Aferições virou genérico: `TIPOS_CICLO` em
  `services/afericoes_ciclos_service.py` diz tabela, coluna de data e quais postos cada tipo
  cobra; `faltas_por_ciclo(..., tipo=)`, `parametros_ciclo`, `ciclo_de`. A tela de parâmetros é a
  mesma (`afericoes_parametros.html` com `titulo`/`evento`, via `_tela_parametros_ciclo`).
  Conferido: o aviso das Aferições de 10 e 11/2026 saiu idêntico ao de antes da mudança.
- **Recusa não pode apagar o que foi digitado** (corrigido em 10/11/2026, no primeiro teste na
  nuvem): o envio recarregava a página, e qualquer recusa — um campo obrigatório em branco — voltava
  com o formulário vazio e sem as fotos. Agora a tela envia por `XMLHttpRequest` (cabeçalho
  `X-Drenagem-Ajax`, com % de envio no botão); o servidor responde JSON (`falhar()` em
  `informar_drenagens`, com a coluna e o campo para a tela marcar em vermelho) e a página não sai do
  lugar. Antes de enviar, `conferirNaTela()` já barra os obrigatórios em branco. Os exemplos cinzas
  nas células ("TQ 1", "0", "1") pareciam valores preenchidos e foram a causa da recusa; ficam
  (orientam, pedido do cliente), claros e em itálico — a conferência é que garante o digitado.
  Sair da página ou trocar de posto com dado não gravado pergunta antes.

---

# Módulo Vendas

## Menu: Combustíveis e Eletropostos (03/12/2026)

O menu de Vendas (`sistema.menu_vendas`, `templates/menu_vendas.html`) virou primeiro nível com dois botões: **⛽ Combustíveis** (`/menu_vendas/combustiveis`, `menu_vendas_combustiveis.html` — tudo o que era o menu de Vendas) e **⚡ Eletropostos**. **Nenhuma permissão nova para Combustíveis**: o botão aparece com qualquer uma das opções antigas (`OPCOES_VENDAS_COMBUSTIVEIS` em `routes/sistema_routes.py`), então quem via uma tela continua vendo, um nível abaixo. Quem só pode uma das duas portas entra direto nela. O Voltar das telas de combustíveis aponta para `sistema.menu_vendas_combustiveis` — tela nova de combustíveis usa esse endpoint, não `menu_vendas`.

**Ramos por empresa** (18/12/2026, `migrations/ramos_de_venda_por_empresa.sql`): `vendas_parametros.opera_combustiveis` / `opera_eletropostos` / `opera_moda` dizem quais das três portas a empresa tem; vale **inclusive para o superusuário**, e a permissão do usuário continua por cima. EMP010 só combustíveis; EMP012 combustíveis e eletropostos; EMP015 só moda. Empresa sem linha tem todas. **Não há tela: muda-se no banco.** Leitura em `services/vendas_ramos_service.py`; a trava está no menu e no `before_request` do blueprint de Vendas (o ramo sai do endereço: `/vendas/eletropostos`, `/vendas/moda`, o resto é combustíveis). Com uma porta só, Vendas entra direto nela e o Voltar vai ao menu principal (`url_voltar_do_ramo`).

## Eletropostos (03/12/2026)

Venda de energia nos carregadores de carro elétrico (EMP012: Abolição, Leste Oeste e Santa Júlia, desde 26/11/2026). `routes/eletropostos_routes.py` (rotas no blueprint de Vendas, importado no fim de `vendas_routes.py`), templates em `templates/eletropostos/`, `migrations/criar_eletropostos.sql`. Permissões (`VENDAS`): `MENU_ELETROPOSTOS` 820, `CONSULTAR_ELETROPOSTOS_SINTETICAS` 825, `CONSULTAR_ELETROPOSTOS_DIARIAS` 830, `IMPORTAR_ELETROPOSTOS` 835, `CONFIGURAR_ELETROPOSTOS` 840 — nenhuma concedida; o menu abre com qualquer uma. **Controle à parte dos combustíveis**: nada entra em `vendas_diarias`.

- **Importação**: o CSV de **sessões** do portal da operadora (JSL-CarCharge, sistema Voltbras; `;`, uma linha por recarga) vai para `eletropostos_sessoes`, única por `(cod_empresa, id_sessao)` — reimportar **atualiza** (pagamento pré-autorizado vira capturado), não duplica. COPY numa temporária + `INSERT ... ON CONFLICT DO UPDATE`. Dinheiro vem com vírgula decimal e kWh com ponto (`_numero` trata os dois); datas `03/12/2026 - 02h03`, hora local. `data` = dia do início da recarga.
- **Posto** pelo texto da coluna `ELETROPOSTO`, cadastrado em `eletropostos` (Configurações), casado sem acento/maiúscula/espaço duplo. Texto sem cadastro é **ignorado e listado** no resultado. Posto com sessão não se exclui — desativa.
- **Venda = `valor_final`** (o que o cliente pagou). `valor_pre_autorizado` é só a reserva no cartão antes da recarga — não é cobrança. Sessão cancelada vem com 0 kWh e R$ 0 e fica gravada ("sem energia" na tela: várias seguidas indicam carregador com problema — Leste Oeste, 28/11).
- **Margem bruta = venda − operador − energia**, nunca gravada. `eletropostos_parametros` por **vigência** (dia 1 do mês, vale até a próxima): `pct_operador` (15% na EMP012) e `custo_kwh_energia` da empresa — o **padrão** para posto sem custo próprio (EMP012: R$ 1,00 arbitrado, desde 09/2026).
- **Custo da energia por posto** (04/12/2026, `eletropostos_custos_energia`, `migrations/criar_eletropostos_custos_energia.sql`, bloco em Configurações): vigência por posto, `custo_kwh_energia` (fora da ponta, ou único) e `custo_kwh_ponta` (em branco = igual). Os postos compram diferente: Abolição é **B3 monômia** na COSERN (conta 11/2026: TUSD + TE = 16.354,39 / 15.881,35 kWh = **R$ 1,0298/kWh** com ICMS e PIS/COFINS, sem a iluminação pública; mesmo preço na ponta), desde 09/2026; Santa Júlia (10) compra no **mercado livre**: a energia da NC Energia (contrato VE-1128-2024, R$ 0,3347 por kWh consumido com encargos e ICMS-ST) + a distribuição na COSERN, **A4 Livre Verde** (uma entrada só, as duas contas somam; out/2026): **R$ 0,4903 fora da ponta e R$ 1,7470 na ponta**. Leste Oeste (6) é **A4 Horo-sazonal Verde** cativa (nov/2026): **R$ 0,5351 fora e R$ 3,3398 na ponta**. Nos dois o valor gravado é o **custo variável** (TUSD + TE/energia por kWh); a demanda contratada de 160 kW (R$ 3.217 na Santa Júlia, R$ 6.318 na Leste Oeste) é paga com ou sem carregador e fica fora — os detalhes estão na observação de cada linha. Os três desde 09/2026. Com a venda na ponta a R$ 2,20 (R$ 1,87 líquido do operador), a **Leste Oeste perde R$ 1,47 por kWh na ponta** (empataria a ~R$ 3,93). **Toda soma de vários postos soma a energia de cada um** (`_somar_resultados`, `_somar_energia`), nunca kWh total × um custo.
- **Ponta × fora da ponta**: a recarga é da ponta pela **hora de início**, 17h30–20h30 de seg a sex (`SQL_PONTA` / `_eh_ponta`, calculado na consulta; feriados não descontados). É a regra com que o operador cobra R$ 2,20 desde 01/12/2026 (antes, R$ 1,79 a qualquer hora). Energia = kWh fora × custo fora + kWh ponta × custo ponta. Vendas Sintéticas tem o quadro **Ponta × Fora da ponta** (sessões, kWh, venda, preço, custo, energia, MB por faixa e posto); as listas de recargas marcam PONTA.
- **Vendas Sintéticas**: resumo do mês por posto (sessões, kWh, venda, R$/kWh, operador, energia, MB) + grades mês × posto de kWh, venda e MB com mapa de calor (escala das células e outra da coluna TOTAL). **Projeção** só no mês mais recente com venda e enquanto faltar dia: base = vendido **até a véspera da última importação** (o dia em que se importa vem pela metade e nunca entra, mesmo abrindo a tela dias depois; 18/12/2026), e cada posto projetado pelos **dias em que operou** no mês (posto que começou no meio do mês não é dividido pelos dias sem carregador).
- **Quadro PROJEÇÃO / RESULTADO FINAL** no topo das Vendas Sintéticas, no desenho do quadro de combustíveis mas com cabeçalho **verde e letra branca** (para não confundir os dois): só sessões, kWh, valor e MB do mês escolhido (projetado no mês em andamento) — MB/kWh, kWh/dia e MB/dia saíram a pedido do cliente e ficam comentados no código (o "por dia" dividia pelos dias de operação). Cada linha abre o detalhamento do mês. Embaixo do quadro, data e hora da última importação, como no de combustíveis.
- **Detalhamento** nas Vendas Sintéticas (`templates/eletropostos/_detalhe.html`, `GET /vendas/eletropostos/api/detalhe`): clicar numa célula das grades abre o mês daquele posto dia a dia (no TOTAL, todos os postos), com mapa de calor na coluna clicada, média/dia e projeção; clicar no dia abre as recargas uma a uma, com "← Voltar ao mês".
- **Vendas Diárias**: mês/ano + posto; aba **Por dia** (do primeiro ao último dia com recarga, total e quadro por posto) e aba **Recargas** (analítico, sessão a sessão; clicar no dia filtra).
- Os dois relatórios do portal se cruzam por `ID_DO_PAGAMENTO` (sessões) = `ID DO PAGAMENTO` (histórico de pagamentos, xlsx, horário em UTC). O histórico traz a taxa da Voltbras (cartão ~9,4% até 28/11, ~7% depois; carteira digital sem taxa) e a quantia que vai à JSL — **não** o repasse ao posto, que é contrato. Por decisão do cliente a tela usa o percentual fixo do operador, não esse arquivo.

## Moda — faturamento da confecção (15/12/2026)

Terceiro botão do menu de Vendas, **👕 Moda** (ao lado de Combustíveis e Eletropostos; `OPCOES_VENDAS_MODA` em `routes/sistema_routes.py` — com uma porta só, o menu entra direto nela). `routes/moda_routes.py` (blueprint de Vendas, importado no fim de `vendas_routes.py`), templates em `templates/moda/` (reaproveitam `eletropostos/_estilo.html` e `_flash.html`, cor própria em `moda/_estilo.html`), `migrations/criar_moda_faturamento.sql`. Permissões (`VENDAS`): `MENU_MODA` 850, `CONSULTAR_MODA_FATURAMENTO` 855, `IMPORTAR_MODA_FATURAMENTO` 860 — nenhuma concedida. Nada entra em `vendas_diarias`.

- **Importar Faturamento**: CSV do relatório de faturamento do TOTVS Moda (`CLIENTE;NOTA;Ds. Produto;QTD FAT.;VLR. UNIT.;TOTAL;EMISSAO;ENTREGA;CLASSIFICACAO`, `;`, latin-1, números no formato brasileiro com até 6 casas), uma linha por item de nota → `moda_faturamento_itens` (o detalhe). A **filial é escolhida na tela** (sugere a 1, a matriz — o arquivo "Faturamento MTZ" é dela). A última linha do relatório é o total (sem nota nem produto): a soma dos itens tem que fechar com ela, senão **nada é gravado**; uma linha ilegível também barra tudo. Reimportar **substitui os meses do arquivo** naquela filial (COPY via `copiar_linhas`).
- **Três vendas, nenhuma é coluna**: `tipo_da_classificacao` — `PRODUTO FACCAO` = **Facção** (serviço: a MUB costura a peça do cliente), `PRIVATE LABEL` = **Private Label** (peça completa na marca do cliente), `PRODUTO PROPRIO` = **Produto Próprio** (a marca própria, Colliman); classificação nova cai em **Outros**, que só aparece quando existe. Markup/custo ainda não existe.
- **Consultar Faturamento** (`/vendas/moda/faturamento`): um ou **vários meses do ano somados** (caixinhas com Selecionar todos, `mes` repetido na URL, `templates/components/filtro_meses.html`, o mesmo do Resultado da Indústria), setas pelos meses com faturamento (com vários, os mesmos meses do ano vizinho, se houver), filial em **caixinhas** (várias de uma vez, `filial` repetido na URL, nenhuma = Todas; só aparece com mais de uma com dados) e **sem botão Filtrar**: mexer em qualquer controle já filtra (22/12/2026); **quadro-resumo no visual do quadro amarelo de combustíveis** (nome fantasia + mês no topo amarelo, uma linha por venda, **do maior faturamento para o menor**; colunas estreitas valor, preço médio por peça, peças e itens — nesta ordem, pedida pelo cliente, sem %; o **total fica fora do quadro, sem a palavra TOTAL**, impresso logo abaixo de cada coluna; hora da última importação embaixo, `(parcial)` no mês corrente), por cliente (uma coluna por venda e total com mapa de calor `cor_excel_51`), por dia de emissão e a lista de notas, que abre os itens ao clicar. Tudo calculado na consulta.
- **Consultar Faturamento Anual** (`/vendas/moda/faturamento/anual`, `moda/faturamento_anual.html`, mesma permissão do Consultar Faturamento, 22/12/2026): três matrizes mês × filial de um ano — valores, **preço médio por peça** (valor ÷ peças; o cliente pediu "custo unitário", mas não há custo por peça gravado) e quantidades. Reaproveita as grades e o mapa de calor das Vendas Sintéticas dos postos (`montar_grade_sintetica`, `montar_grade_mun`): TOTAL à esquerda, uma escala para todas as filiais e outra na coluna TOTAL. O mês em andamento aparece como parcial e soma no TOTAL, mas fica fora de MED e PROJ 12 M; nada é projetado. Clicar abre o Consultar Faturamento já filtrado.
- **Carga EMP015, ano de 2026** (16/12/2026, por script, numa transação): Fábrica (1) de jan a dez com 9.777 itens e R$ 10.723.756,56; Loja São José (11) com 4.681 itens e R$ 1.116.593,40; Loja CCAB Sul/Petrópolis (12) com 1.990 itens e R$ 491.404,80; Outlet Terras Potiguares (13), de 31/05 a dez, com 444 itens e R$ 150.973,10. Dezembro está parcial. Cada arquivo fecha com o total do relatório, e nenhuma nota se repete entre arquivos. **Agosto e setembro da Fábrica vieram partidos em dois arquivos** (`082026_1`/`_2`, `092026 01 10`/`11 30`). Importar um de cada vez pela tela apagaria a primeira parte, porque cada importação substitui o mês. Por isso o script apagou cada mês uma vez e inseriu os dois arquivos. O novembro reimportado era idêntico ao que já estava no banco (as mesmas 1.560 linhas). O zip "janeiro a junho" repete os arquivos da Fábrica e não foi usado. Nas lojas, o cliente vem em branco (venda ao consumidor) e uma linha é uma peça. **Venda entre filiais**: a Fábrica fatura para a Terras Potiguares (52 itens, R$ 38.370,90 em 2026), e o Outlet revende. Somar todas as filiais conta essas peças duas vezes. **Decisão (16/12/2026): fica como venda** até o cliente definir a conciliação. O que a loja ou o Outlet manda à Fábrica pode ser pagamento de fornecedor e não mera transferência entre filiais, e falta separar uma coisa da outra.
- **Carga EMP015, novembro/2026** (Fábrica): 1.560 itens, 123 notas, 21.050 peças, R$ 1.350.827,69 — facção 446.281,73 (33%), private label 862.139,96, produto próprio 42.406,00; fecha com o total do relatório. A nota 11642 (R$ 7.176,63) veio **sem cliente** no arquivo, e a Terras Potiguares (Outlet, filial 13 da própria MUB) aparece como cliente (R$ 6.076, 3 notas) — venda entre filiais.

## Parâmetros (origem da importação do painel)

`vendas_parametros` (`migrations/criar_tabela_vendas_parametros.sql`), uma linha por empresa. Hoje só `sistema_origem_painel`: `WEBPOSTOS` (EMP010/011/011ADM/012) ou `OCLOSET` (EMP013). Empresa sem linha = WebPostos. Tela em `Vendas → Parâmetros` (`templates/vendas_parametros.html`, permissão `VENDAS/PARAMETROS` 770). Os rótulos saem de `SISTEMAS_ORIGEM_PAINEL`; o selo "Origem: …" nas telas de importação vem do template global `origem_painel_empresa()` (cacheado em `g`).

## Agrupamento de Filiais (21/12/2026)

**Configurações → Agrupamento de Filiais** (`/configuracoes/agrupamento-filiais`, `config_agrupamento_filiais`, `CONFIGURACOES/AGRUPAMENTO_FILIAIS` 140, não concedida): para cada filial, "sozinha" ou "dentro de" outra. Tabela `filiais_agrupamentos` (`migrations/criar_filiais_agrupamentos.sql`, uma linha por filial **absorvida** → `cod_filial_destino`); o Salvar reescreve a lista da empresa e recusa cadeia (destino que também está dentro de outra). Carga: **EMP012, LO GNV (7) dentro do LO (6)** — o WebPostos traz o Leste Oeste em dois cadastros, e a 7 só vende GNV.

- **Nada é regravado**: `vendas_diarias` continua com a filial de origem; o agrupamento é na leitura (`services/agrupamento_filiais_service.py`): `expr_filial()` devolve o `CASE` que troca a filial no SQL, `agrupar_lista_filiais()` tira a absorvida da lista e dá ao destino os dois nomes ("LO + LO GNV"), `filial_agrupada()` converte a filial pedida na URL. Cache por requisição em `g`.
- **Armadilha**: `SELECT {expr} AS cod_filial ... GROUP BY cod_filial` agrupa pela coluna ORIGINAL (o Postgres prefere a coluna de entrada ao apelido). Agrupar pela posição (`GROUP BY 1`).
- Vale em Consultar Vendas Sintéticas (grades, projeção por posto, quadro de preços, rankings e detalhamento), Consultas, Consulta por Produto, Resumo, Margem Unitária, Vendas por Dia e Análise de Vendas (`obter_filiais_ativas` já devolve a lista agrupada) — e, por usarem `_agregar_diarias_sintetico` / `_detalhe_mes_filial`, também na Performance de Gerentes e no Acompanhamento de Metas. **Não vale** em Operações, Financeiro, Informar Vendas Extras nem nas observações gravadas da importação. Conferido: LO + LO GNV em 11/2026 = 172.681,657 + 31.239,964 = 203.921,621 L, total da empresa inalterado.

## Consultar Vendas Sintéticas — rever mês que passou

`GET /vendas/painel-diarias?ano=&mes=`: setas verdes ← → acima do quadro andam pelos meses com venda (sem parâmetro, abre o mais recente). `_agregar_diarias_sintetico(..., ate=(ano, mes))` corta os meses seguintes em todos os painéis, inclusive MED/PROJ 12 M e a janela do nome da filial (`ate_ano`/`ate_mes`). Só o mês mais recente com venda é projetado; o quadro diz **PROJEÇÃO** nele enquanto faltar dia e **RESULTADO FINAL** nos demais.

**Quadro de preços por combustível** (18/12/2026, `_precos_por_combustivel`), entre o quadro amarelo e os rankings, nas mesmas cores: uma linha por combustível do cadastro com compra, venda e MUN médias do mês em tela, e TOTAL. Tudo ponderado pela quantidade; o TOTAL é soma ÷ quantidade total, nunca a média das linhas. Cada posto pesa pelo mesmo fator de projeção do painel (`meta["fator_por_filial"]`, venda extra fora dele), para a MUN do TOTAL ser a do quadro de cima. O que não casa com o cadastro (ARLA) vira linha própria no fim. Mapa de calor `cor_excel_51` só na coluna MUN, entre os combustíveis (TOTAL fora da escala, em verde claro). Nada gravado.

**Observações** embaixo desse quadro (18/12/2026, `vendas_observacoes`, `migrations/criar_vendas_observacoes.sql`, `services/vendas_observacoes_service.py`): margens estranhas, **gravadas no fim da importação de vendas diárias** (WebPostos), que reescreve os meses do arquivo; a tela só lê. Uma mensagem por posto × combustível, com os motivos juntos: margem do mês abaixo da metade ou acima do dobro da mediana da rede; dia vendido abaixo do custo (vermelho, vem primeiro); margem do último dia abaixo da metade da do próprio mês; compra do último dia mais de 10% fora da mediana da rede. Limites em constantes no topo do serviço. Venda extra fica fora. Mudou a regra ou corrigiu custo direto no banco: rodar `gravar_observacoes_periodo` de novo para o mês.

## Importar Painel — O Closet (EMP013)

`GET/POST /vendas/painel/importar` decide o formato pela origem da empresa: WebPostos segue no fluxo Excel de sempre; `OCLOSET` cai em `importar_painel_ocloset` + `templates/vendas_importar_painel_ocloset.html`.

O arquivo é o CSV "vendas item por pagamento" (`;`, uma linha por item). Lido por `ler_csv_ocloset`:

- **quantidade** = número de linhas
- **valor** = soma de `Total do item` — **não** de `Líquido recebido`, que se repete em todas as linhas da mesma nota (somar a coluna multiplicaria a venda) e vem vazio em itens sem pagamento
- **custo** = soma de `Custo total`; vazio ou zero vira metade do valor do item (equivale a metade do preço unitário por peça)
- **margem bruta** = valor − custo
- **dias** = datas distintas no arquivo (não o intervalo do calendário)

Sem filtro de Status — todas as linhas entram. A projeção do mês é a média diária × dias do mês informado; `dia_base` gravado em `vendas_painel_importacoes` é a quantidade de dias lidos. EMP013 tem uma filial só (cod_filial 1); com mais de uma, tudo vai para a primeira e a tela avisa.

## Importar Vendas Diárias — erros de custo

`POST /vendas/diarias/importar` (fluxo WebPostos) confere cada linha com `tipo_erro_custo_venda` e mostra, no fim da própria tela, o quadro vermelho das linhas com o custo errado, agrupadas por posto (`resumir_custos_suspeitos`, `templates/vendas_importar_diarias.html`). **A importação grava do mesmo jeito** (decisão do cliente, 13/10/2026): o arquivo é o que o WebPostos tem, e o quadro existe para não gravar isso calado. Tipos: `Custo fora de escala` (custo > `FATOR_CUSTO_FORA_DE_ESCALA` = 3 × preço de venda), `Custo maior que o preço de venda`, `Margem bruta negativa`. A lista não é persistida — só aparece na resposta da importação.

**Posto renomeado no WebPostos** (`APELIDOS_FILIAL_IMPORTACAO`, em `services/apelidos_filiais.py`, **provisório**): durante a troca o relatório traz o mesmo posto com os dois nomes, e o nome que não casa com `nome_filial_importacao` era pulado — foi assim que Carnaubais (EMP012, filial 11) ficou sem o 12/11, quando "AUTO POSTO SAO JOAO CARNAUBAIS" virou "POSTO CARNAUBAIS" no meio do dia 11. O cadastro ficou com o nome **novo** e o antigo é apelido dele. Vale na importação de vendas diárias (WebPostos) e, desde 17/11/2026, nas importações de PDF do fluxo de caixa (`carregar_filiais_importacao`): as duas seções "Filial:" caem na filial 11, e no analítico `consolidar_contas_repetidas` soma numa linha só a conta que veio nas duas (senão a conferência do detalhamento, que é conta a conta, divergiria). Quando os arquivos pararem de trazer o nome antigo (dezembro/2026), apagar a entrada. Faltas de caixa e abastecimentos não conhecem o apelido.

Origem: em 09–13/10/2026 o etanol de 5 postos da EMP010 veio a ~R$ 3.580 o litro (entrada digitada errada no WebPostos) e a margem do dia fechou em −3,6 milhões, com a tela dizendo "concluída com sucesso".

**Correção automática do custo irreal** (17/12/2026, `services/correcao_custo_vendas.py`, `corrigir_custos_irreais`, chamada antes da limpeza do período): em 13 e 14/12/2026 o WebPostos mandou o custo do Pocinhos I (12) e da Catingueira (23) igual ao preço de bomba (gasolina 6,32 contra ~4,90, S10 7,29 contra ~5,80) e o suporte ainda não corrigiu na origem. A regra é por **posto × produto × dia** (o custo errado vale para todas as linhas do dia, inclusive as vendidas acima dele): corrige quando alguma linha tem custo **≥** preço de venda **e** o custo médio do dia passa em mais de 10% (`LIMITE_DESVIO_CUSTO`) a mediana dos dias vizinhos (±7, `JANELA_DIAS_VIZINHOS`; do arquivo e, fora do período dele, de `vendas_diarias`). Custo novo = média do dia bom mais próximo antes e do mais próximo depois; margem = valor − custo × quantidade. Só corrige custo **alto**: venda abaixo de um custo normal (Conceição II, S10 a 5,99 com custo 6,00) continua no quadro vermelho. O que foi corrigido sai do vermelho e aparece num **quadro laranja** que diz que o erro continua no banco de dados do WebPostos (pedido do cliente) — custo do WebPostos, custo gravado, de que dias saiu, margem antes e depois. Nada da correção é persistido além do próprio custo gravado. As 20 linhas de 13–14/12 já gravadas foram corrigidas direto no banco com a mesma conta (margem −1.451,18 → 14.480,55); a regra reproduz os mesmos 8 custos.

## Informar Vendas Extras (17/11/2026)

`GET /vendas/extras` (`VENDAS/INFORMAR_VENDAS_EXTRAS` 728, `migrations/criar_vendas_extras.sql`; concedida só à Heloísa na EMP010, `migrations/conceder_vendas_extras_heloisa.sql`, 20/11/2026), botão verde no menu de Vendas. Venda real que não veio no relatório do WebPostos: data, posto, produto (do cadastro `combustiveis`), preço de compra (opcional), preço de venda, quantidade e observação; filtro ano (setas ← →) + posto, inclusão/edição numa linha do próprio bloco, excluir pelo `id`. **Valor = preço × quantidade e margem = valor − compra × quantidade são calculados no servidor**, nunca digitados.

- **Não tem tabela própria: é uma linha de `vendas_diarias` com `venda_extra = true`** (colunas novas `venda_extra`, `observacao`, `atualizado_em`). Por isso entra sozinha em Consultar Vendas, Consulta de Estoques (no relatório do **dia seguinte**, como toda venda), Perdas e Sobras, Resumo, Margem Unitária etc. A descrição e o `codigo_produto` são copiados da grafia mais usada pelo posto nos últimos 90 dias (`_descricao_venda_extra`) — senão a extra viraria uma linha à parte nas consultas e Perdas e Sobras, que casa por `codigo_produto`, não a veria.
- **A reimportação não a apaga**: `limpar_importacao_diaria_periodo` tem `AND NOT venda_extra`. Qualquer DELETE novo em `vendas_diarias` precisa da mesma condição.
- **Conta para o gerente** (decisão do cliente, 17/11/2026 — a primeira versão a tirava): entra em Performance de Gerentes (Vendas e Acompanhamento de Metas — % atingido, prêmio, pontos), sempre fora do fator de projeção. Por isso as colunas de combustível de `gerentes_vendas` separam `quantidade_extra` antes de projetar, e o REALIZADO do Acompanhamento vem de `quantidade_realizada` (novo em `_agregar_diarias_sintetico`), não de `venda ÷ fator`. SJ Piranhas 11/2026: 76.653 realizado, 130.992 projetado, 100,8% da meta de 130.000. `sem_extras=True` ficou na função, sem uso.
- **Fora da projeção**: nas Vendas Sintéticas a extra é somada por fora do fator do mês (multiplicá-la inventaria outras iguais) e não conta como dia com venda (`dia_base`). Também fica fora da média de vendas/dia da Consulta de Estoques, que estima o giro.
- **Ligada a um descarrego** (Operações → Informar Descarregos, destino "Venda Extra", ver Coligadas → Descarrego para Venda Extra): coluna **Descarrego** mostra o descarrego e a compra, ou "Sem descarrego" em vermelho. Ligada, a venda **não se exclui** e data/posto/produto/quantidade **não mudam** (recusado no servidor; preço e observação mudam) — exclua o descarrego antes.
- **`vendas_routes.py` abre a sua própria conexão** (`get_connection` local, não o de `db.py`): fora da conexão por requisição. Para testar numa transação única é preciso trocar as duas.
- Primeira: EMP010, posto 9 (SJ Piranhas), 17/11/2026, Diesel S10, 14.550 L × R$ 6,99 = R$ 101.704,50, compra R$ 6,18 (preço do pedido 3194, de 11/11, usado só como referência).

## Análise de Vendas (IA)

`GET /vendas/analise` (`VENDAS/ANALISE_VENDAS` 810, `migrations/permissao_analise_vendas.sql`, não concedida), botão no menu de Vendas. Escolhe-se 1 a 4 semanas e o dia final (sugerido: o último dia **completo** com venda — o dia de hoje vem pela metade) e a tela compara o período com o anterior de mesma duração, na rede e posto a posto.

- **Duas metades, de propósito** (`services/analise_vendas_service.py`): os números (litros/dia, preço, custo, margem, variação, diferença para a rede) são calculados em Python por `coletar_analise` e aparecem na hora; a IA recebe esses mesmos números (`montar_dados_ia`) e devolve só texto — resumo, pontos da rede e, por posto, situação + diagnóstico + sugestões em centavos. A IA não produz número que a tela exiba como dado.
- **Claude via SDK `anthropic`** (`pedir_diagnostico`): modelo em `MODELO_ANALISE`, saída estruturada por `ESQUEMA_RESPOSTA`, instruções em `INSTRUCOES_ANALISTA`. Precisa de `ANTHROPIC_API_KEY` no ambiente do servidor; sem ela a tela mostra os números e avisa que não há diagnóstico.
- **Roda em segundo plano**: `POST /vendas/api/analise/iniciar` coleta os dados na requisição e dispara uma thread só com a chamada da IA (leva de 1 a 3 min); a tela consulta `GET /vendas/api/analise/andamento/<job>`. Os jobs ficam em memória, como o `IMPORT_PROGRESS` — depende de o gunicorn ter um worker só. O job é amarrado a `(id_usuario, cod_empresa)`.
- **Mudança de preço não sai do preço médio do dia.** O mesmo combustível vende no mesmo dia a vários preços (cartão, à vista, frota), e a média oscila com a mistura. O que vai para a IA são as `faixas_preco`: cada preço praticado com a fatia do volume e o primeiro/último dia em que vendeu — aumento aparece como uma faixa que termina e outra que começa.
- **Conta de empate** (`variacao_volume_empate`): subindo c centavos sobre a margem por litro m, o posto pode perder até `c/(m+c)` do volume e ainda ganhar o mesmo em reais; baixando, precisa vender `c/(m−c)` a mais. Vai pronta no JSON da IA (`empate`, degraus de `CENTAVOS_EMPATE`), que é instruída a citá-la em toda sugestão de subir/baixar; e `anexar_empate` recalcula o número de cada sugestão no Python, que é o que a tela destaca (⚖) — não o número que a IA escreveu.
- Linha com custo fora de escala (`FATOR_CUSTO_FORA_DE_ESCALA`) conta litros e valor, mas fica fora do custo médio. Produtos casados por `_cod_produto_das_vendas`, como na Margem Unitária.
- Nada gravado: cada clique em Analisar refaz tudo e gera uma chamada paga à IA.

## Resumo de Vendas

`GET /vendas/resumo` (`VENDAS/RESUMO_VENDAS` 775, `migrations/permissao_resumo_vendas.sql`, não concedida), botão logo depois de Consulta por Produto. Filtro mês/ano (abre no mês da última venda) + posto (vazio = todos): **uma linha por produto** com preço de custo, preço de venda, margem unitária, quantidade, valor e margem bruta, e TOTAL no rodapé. Unitários ponderados pela quantidade (custo = `Σ(custo×qtd)/Σqtd`, venda = `Σvalor/Σqtd`, MUN = `Σmargem/Σqtd`), também no total. Setas ← → de mês iguais às do matricial (na virada do ano o ano acompanha). Ordenação **sempre do maior para o menor** por qualquer coluna numérica (`ordem`, seletor ou clique no cabeçalho; padrão quantidade), e mapa de calor `cor_excel_51` **por coluna**, só nas linhas de produto — no preço de custo a escala é invertida (caro = vermelho), como na Margem Unitária. **Pizza ao lado da tabela** da coluna ordenada, só quando ela é quantidade, valor ou margem bruta (`COLUNAS_PIZZA_RESUMO` — preço e margem unitária não têm fatia), **em percentual, nunca em valor**. É o desenho de Conferir Caixas (`montarPizzaSVG`, SVG sem biblioteca): sem legenda, cada fatia com nome e % do lado de fora ligado por linha guia, fatias < 3% juntas no lado mais vazio e < 2% em fonte menor — copiado, com medidas menores (bloco fixo de 540px) para caber ao lado da tabela sem rolar a página numa tela de 1680px. Margem bruta negativa fica fora da pizza, listada embaixo dela. Produto = a `descricao` de `vendas_diarias` com as grafias juntadas por `_produto_resumo`: sem ponto final ("…FROTA." = "…FROTA"), sem espaço duplo ("OLEO DIESEL  S10" = "OLEO DIESEL S10", EMP012) e sem o "B" do diesel ("OLEO DIESEL B S500" = "OLEO DIESEL S500", EMP012 — todo diesel de bomba é B); FROTA continua linha própria. Linhas com custo fora de escala (`FATOR_CUSTO_FORA_DE_ESCALA`) entram na conta, mas a tela avisa em vermelho. Nada gravado.

## Margem Unitária por Dia

`GET /vendas/margem_unitaria` (permissão `VENDAS/MARGEM_UNITARIA` 780, `migrations/permissao_margem_unitaria_vendas.sql`, sem conceder a ninguém). Grid de **um dia**: linhas = combustível × (Compra / Venda / Margem), colunas = os postos. A data sugerida é o **último dia com venda** em `vendas_diarias`. Três checkboxes no cabeçalho escolhem quais dos três blocos aparecem (desmarcar todos volta aos três). Seletor de **posto** (`filial`, vazio = todos): recorta as colunas para um posto só, mas o mapa de calor continua calculado com a **rede inteira** — a cor diz onde o posto está em relação aos demais; produto que o posto não vendeu no dia some.

- A sequência dos combustíveis é a do cadastro `combustiveis` (o mesmo dos tanques, em Operações), não a das vendas, com os **adicionais** de `PRODUTOS_ADICIONAIS_MARGEM` logo depois — hoje só **Gás Natural**, que é vendido (filiais 4 e 5 da EMP011) mas não tem tanque, e por isso **não entra em `combustiveis`**.
- `vendas_diarias` traz **várias linhas por filial/produto/dia** (uma por preço praticado), então os três números são **médias ponderadas pela quantidade** — compra = `Σ(custo×qtd)/Σqtd`, venda = `Σvalor/Σqtd`, margem = `Σmargem_bruta/Σqtd`. Nada persistido.
- A descrição do sistema de origem ("GASOLINA C COMUM", "DIESEL COMUM", "DIESEL S10 FROTA.") é encostada no produto pela **mesma regra de palavra-chave da Consulta de Estoques** (o `CASE` de `services/estoques_service.py`), em `PALAVRAS_PRODUTO_MARGEM` / `_cod_produto_das_vendas`: a primeira palavra encontrada decide, e a ordem importa. Mudar uma sem a outra faria as duas telas divergirem. Além do `CASE` de estoques: `NATURAL`/`GNV` → Gás Natural e **`DIESEL` sem sufixo → S500** ("DIESEL COMUM" é o S500). O que não casa fica **de fora do grid** e é listado num aviso amarelo, para a diferença não sumir calada — exceto o que está em `PRODUTOS_IGNORADOS_MARGEM` (hoje **ARLA**), que sai calado por não ser combustível.
- **Produto sem venda no dia não vira linha** (a EMP011 não trabalha Gasolina Especial, e a faixa vazia dela só ocupava espaço). A lista de linhas é, portanto, a do dia consultado, não a do cadastro inteiro.
- Valores com **2 casas** e centralizados; os rótulos (combustível e Compra/Venda/Margem) à esquerda.
- Mapa de calor de 51 faixas (`cor_excel_51`, o mesmo do matricial) **por linha**: cada linha se compara de posto a posto. Na linha de **Compra a escala é invertida** (`minimo + maximo - valor`) — comprar caro é o ruim, então o preço alto vai para o vermelho e o baixo para o verde; em Venda e Margem, alto é verde.

---

# Módulo Performances

## Avaliações de Funcionários (Criar → Executar → Consultar)

Reorganizado em 19/10/2026 (`migrations/criar_avaliacoes_funcionarios_filiais.sql`). Antes a avaliação nascia dentro de Executar, funcionário a funcionário, e Consultar nem tinha template.

- **Criar Avaliações** (`/performances/avaliacoes/criar`, `PERFORMANCES/CRIAR_AVALIACOES` 1105, não concedida): mês/ano com setas ← →, grade das avaliações do mês e linha nova no próprio bloco — filiais (seletor estilo Excel, várias de uma vez), checklist (de Configurar Avaliações) e **cargo** (sugere Frentista). Cria uma `performances_avaliacoes_filiais` por filial (única por empresa/filial/ano/mês/checklist — repetir não duplica, avisa) e já vincula os ativos do cargo. Enxerga a empresa inteira.
- **O vínculo é a própria execução** (`performances_execucoes.id_avaliacao_filial`, uma por funcionário, com os itens do checklist copiados) — sem tabela de vínculo à parte. Tela **Vincular** (`/criar/<id>/vincular`): todos os ativos da filial, de qualquer cargo, com checkbox que grava na hora (`POST /criar/<id>/vinculo`, `FOR UPDATE` no cabeçalho contra clique duplo). Desvincular quem já tem nota pede confirmação (409 `precisa_confirmar`) — apaga as notas. Excluir a avaliação da filial é recusado se alguém já foi avaliado.
- "Avaliado" = algum item com nota (`SQL_RESPONDIDA`); a nota nasce 0 e não serve para isso.
- **Executar e Consultar só mostram as filiais do usuário** (`usuarios_filiais`, mesma função de Vistorias, `cod_filiais_vistorias_usuario`; superusuário vê todas). A trava vale também em `preencher_avaliacao` e no `salvar-ajax` (403). Executor nasce em branco e é gravado (`COALESCE`) por quem preenche.
- As 73 execuções antigas (EMP011 05/2026, EMP012 05–10/2026) ganharam cabeçalho na migration. Há um funcionário (id 175) com 3 execuções em 10/2026 na filial 8 da EMP012 — por isso não há índice único por funcionário.

## Metas de Vendas (Performance de Gerentes → Metas)

Meta de venda em **quantidade (litros)** por posto e mês: `vendas_metas` (`migrations/criar_metas_vendas.sql`, única por empresa/filial/ano/mês). Rotas em `routes/performances_routes.py`, seção "METAS DE VENDAS". Permissões `PERFORMANCES/METAS_CONSULTAR` 1190 e `METAS_INFORMAR` 1195 — nenhuma concedida; o submenu (`/performances/gerentes/metas`) abre com qualquer uma das duas.

- **Consultar Metas** (`consultar_metas_vendas.html`): filtro de ano, linhas = 12 meses, colunas = postos + TOTAL, mesmo desenho do bloco de quantidades do painel de Vendas. Mapa de calor **coluna por coluna** (cada posto contra ele mesmo no ano), TOTAL com escala própria. Clicar no mês abre o Informar daquele mês.
- **Informar Metas** (`informar_metas_vendas.html`): mês/ano + todos os postos numa coluna, com a meta do mês anterior e a venda do mesmo mês no ano anterior como referência. Grava o mês inteiro num POST só (sem gravação por tecla). Campo vazio ou zero **apaga** a meta do posto. Valida tudo antes de gravar — um valor inválido não grava nada.
- **Armadilha (01/10/2026)**: sem `ano`/`mes` no corpo o padrão era o mês corrente, e um POST vazio apagou as 23 metas de outubro. Agora o POST sem mês/ano é recusado e **só mexe no posto cujo campo veio no formulário** (`campo not in request.form` → fica como está).
- **Na tela de Vendas do gerente** (`gerentes_vendas`): colunas META e % ATINGIDO, **sempre visíveis**, e a célula do % é pintada pela faixa (`status_meta`): verde-escuro = **supermeta** (≥ 120%, `META_SUPERMETA`), verde ≥ 100%, amarelo de 90% a 100%, vermelho < 90%. % = venda ÷ meta, com o mês corrente **projetado**. **A venda sai de `_agregar_diarias_sintetico`**, a mesma função de Vendas → Consultar Vendas Sintéticas (`/vendas/painel-diarias`) — não de `vendas_unidades_sintetico`, que depende da importação do painel: parada desde 04/09/2026, deixava outubro vazio e setembro com a projeção de 3 dias (Bonito I: 110.038 contra 80.168 real). As colunas de combustível usam o mesmo `FILTRO_SQL_COMBUSTIVEL` e o mesmo fator no mês corrente, para fecharem com o TOTAL; o mês projetado leva o selo `proj.`. O mês corrente com meta entra como linha **antes** da primeira importação (mês futuro não); sem venda, o % fica em branco em vez de um 0% vermelho. A tela é sempre de **um posto só** (a opção "Todos" saiu em 01/10/2026: sem soma, não fazia sentido): quem tem mais de um escolhe, e sem escolha abre o primeiro. `montar_grade_gerente` ainda aceita vários postos — soma as metas e usa só a venda dos que têm meta. Rodapé (TOTAL/MED 12M) fica sem meta: somaria meses sem meta contra meses com meta.
- **Acompanhamento de Metas** (`/performances/gerentes/acompanhamento-metas`, `templates/acompanhamento_metas.html`, `PERFORMANCES/ACOMPANHAMENTO_METAS` 1192 — `migrations/permissao_acompanhamento_metas.sql`, não concedida): botão entre Vendas e Metas no menu de Performance de Gerentes. Filtro mês/ano (abre no corrente) com as setas verdes ← → do matricial, antes do mês e depois do ano (na virada do ano, o ano acompanha), uma linha por posto (os de `cod_filiais_gerente`) com vendido, projeção (só no mês projetado), meta, falta e % atingido, **do maior para o menor %**; posto sem meta vai para o fim, sem posição. Venda da **mesma** `_agregar_diarias_sintetico` da tela do gerente (o % usa a projeção, para os dois fecharem). Mapa de calor `cor_excel_51` só na coluna do %, postos entre si. Total soma só os postos com meta. Nada gravado.
- **Regras de Premiação** (`/performances/gerentes/regras-premiacao`, `templates/regras_premiacao.html`, `PERFORMANCES/REGRAS_PREMIACAO` 1197, não concedida; botão no menu de Performance de Gerentes): `vendas_premiacao_regras` (`migrations/criar_regras_premiacao_metas.sql`), três números — `premio_meta`, `litros_faixa`, `premio_faixa` — por **vigência**: a regra vale do mês dela até a próxima (`regra_premiacao_do_mes`), então mudar a regra é cadastrar outra vigência e o prêmio dos meses anteriores não muda. Carga EMP010 (`Premiação.pdf`): R$ 500 + R$ 250 a cada 10.000 L, desde 10/2026. A tabela "Meta + N litros" do PDF é **gerada** da regra (`exemplos_premiacao`), não cadastrada.
- **Coluna PRÊMIO no Acompanhamento de Metas**, depois de uma coluna em branco após o % (`calcular_premio`, nunca gravado): meta não atingida não premia; atingida, `premio_meta` + `premio_faixa` por faixa **completa** acima da meta, sem teto. Usa a mesma venda do % e da falta — projetada enquanto o mês não fecha, e aí o cabeçalho diz "previsão". Sem regra no mês, a coluna não aparece. Outubro/2026, com 30 de 31 dias: R$ 4.000 em 6 postos. É um valor por posto; o PDF fala em "colaborador".
- **Pontuação** (`vendas_pontuacao_periodos`, `migrations/criar_pontuacao_metas.sql`; nada de pontos gravado): colunas PONTOS MÊS e ACUMULADO no Acompanhamento de Metas. Só pontua quem bateu a meta, pela colocação no % (`ranking_do_mes`): 10, 8, 6, 4 e 2 do 5º em diante. **A colocação é da rede inteira**, seja quem for que olha — recortada pelos postos do usuário, o gerente de um posto seria sempre o 1º —, e por isso a coluna # também passou a mostrar a posição na rede. O período e a sua tabela de pontos são cadastrados em Regras de Premiação (mesma permissão), sobreposição é recusada, e o acumulado (`acumular_pontos`) soma do início do período até o mês, recomeçando no período seguinte. Mês fora de período não mostra as colunas. Mês em aberto usa a projeção, com "previsão" no cabeçalho. Primeiro período EMP010: 10/2026 a 11/2027, definido pelo cliente.
- **Considerar 100%** (`vendas_metas.considerar_atingida`, `migrations/adicionar_considerar_atingida_metas.sql`, 02/12/2026): checkbox por posto e mês entre POSTO e VENDIDO, só em quem vendeu abaixo da meta (ou já está marcado). Marcado, `venda_para_meta` faz o posto contar como meta cheia em %, colocação, prêmio, pontos e acumulado — também na tela de Vendas do gerente; VENDIDO, PROJEÇÃO e TOTAL seguem com os litros reais e a FALTA fica em branco. Nada derivado é gravado. A coluna só aparece (e o `POST .../considerar` só aceita, 403) para quem tem `REGRAS_PREMIACAO`; tem o seu "Mostrar" como as outras. Motivo: Itaporanga, novembro/2026 (99.002 de 100.000).
- **Patos em outubro/2026**: ficou em 99,2% e foi marcado como "Considerar 100%" em 02/12/2026 — R$ 500 e 2 pontos, agora iguais à peça divulgada (`divulgacao/metas_outubro_2026.png`).
- **Setas ← →** trocam de posto (vizinhos na lista de acesso do usuário, sem dar a volta); só aparecem para quem enxerga mais de um posto.
- **Detalhamento ao clicar** (`GET /performances/gerentes/vendas/detalhe`): TOTAL do mês → vendas dia a dia de todos os combustíveis do posto; célula de combustível → dia a dia só daquele combustível. Reaproveita `_detalhe_mes_filial` de `vendas_routes.py` (parâmetros `normalizar` e `produto`, que juntam "GASOLINA COMUM FROTA" e "...FROTA." como a tela faz) — mesma grade, MÉDIA/DIA e projeção da janela de Consultar Vendas Sintéticas. O endpoint confere o posto contra `cod_filiais_gerente` (403), não só a tela.
- **A janela é componente compartilhado**, `templates/components/detalhe_vendas_diarias.html` (CSS + markup + JS de `abrirDetalhe`), usado por `vendas_painel_diarias.html` e `gerentes_vendas.html`. Cada tela define `vpd_url` (o endpoint) antes do `{% include %}`.
- **Carga de outubro/2026 (EMP010)**: 23 postos, 2.482.000 L, da planilha `Metas_Rede_Lucena_Outubro_2026.xlsx`. Os postos foram casados **pela ordem**, que é a do cadastro; três nomes vieram diferentes: "Zona Grande" = 4 Serra Grande, "Itaporimim" = 22 Ipaumirim, "Campina Grande" = 23 Catingueira (este último a confirmar).

---

# Módulo Logística

Montagem de carregamentos: o supervisor liga para as distribuidoras, faz o pedido e monta a carga. Botão 🚛 no menu principal, logo depois de Vendas. `routes/logistica_routes.py` (prefixo `/logistica`), templates em `templates/logistica/`, migration `migrations/criar_modulo_logistica.sql`. Permissões (`LOGISTICA`): `MENU` 2000, `CARREGAMENTOS` 2010, `ACOMPANHAR_CARREGAMENTOS` 2015, `PAGAR_CARREGAMENTOS` 2017, `CONFIGURACOES` 2020.

- **Configurações de Logística**: Códigos dos Postos × Distribuidoras (abaixo), Carretas (`logistica_carretas` — placa + `tanque_01`…`tanque_12`, capacidade em litros, tanque inexistente fica nulo; a capacidade total é somada na consulta), Cavalos (`logistica_cavalos`, placa) e Motoristas (`logistica_motoristas`, nome + CPF formatado). Cavalos, motoristas e **transportadoras** (22/12/2026, `logistica_transportadoras`, `migrations/criar_logistica_transportadoras.sql`: nome curto, nome completo e CNPJ, único por empresa; usada no carregamento, ver Selecionar Transportadora; **logo** na coluna `logo`, `migrations/logo_transportadoras.sql`, bucket `logistica-logos`, sempre reduzido por `reduzir_logo` a no máximo 800 px — PNG se tiver transparência, senão JPEG; arquivo que não abre como imagem é recusado, nunca sobe o original; aparece no cadastro e no topo da folha impressa do carregamento) usam um template só, dirigido por `CADASTROS_SIMPLES`. CNPJ com dígito verificador errado é gravado, mas a tela avisa. Placa única por empresa. Registro usado em carregamento não se exclui (FK) — a mensagem manda desmarcar Ativo; inativo some das opções mas continua aparecendo no carregamento antigo.
- **Distribuidora = `fornecedores_combustiveis`** de Operações. Não criar cadastro paralelo.
- **CNPJ da filial**: coluna `filiais.cnpj`, editada em Configurações → Filiais (validada com 14 dígitos e gravada formatada). Aparece na composição e no resumo; posto sem CNPJ é sinalizado em vermelho.
- **Carregamento** (`logistica_carregamentos` + `logistica_carregamentos_itens`): `numero` sequencial por empresa, gerado ao salvar. Cabeçalho: datas do pedido e do carregamento, carreta, cavalo, motorista, distribuidora. Composição: posto × produto × quantidade × valor unitário + `codigo` alfanumérico (ex.: E99-16 — significado ainda a confirmar com o cliente). Valor de linha, totais por posto e total geral são calculados, nunca gravados. A tela manda a composição inteira e o servidor a **reescreve** na mesma transação do cabeçalho — sem gravação por tecla (ver bugs de Saldos/Antecipação). O resumo embaixo (e o botão Imprimir) mostra o valor a pagar por posto e avisa se o volume passa da capacidade da carreta.
- **Aberto / Fechado** (16/12/2026, `migrations/carregamentos_abrir_fechar.sql`): a tela **grava o próprio carregamento** a cada alteração (Ajax, 0,8 s depois de mexer e ao sair da página com `keepalive`; `POST /logistica/api/carregamentos/salvar`, uma gravação de cada vez, selo "Salvo às hh:mm:ss" no canto). Carregamento novo ganha número na primeira gravação (o endereço vira `/carregamentos/<id>`). Ele nasce `situacao = 'ABERTO'` e, aberto, aceita linha incompleta (as colunas do item são nulas; linha totalmente em branco não é gravada) — não há botão Salvar. **Fechar carregamento** (`POST /carregamentos/<id>/fechar`) confere o que está gravado e só fecha com tudo certo: datas do pedido **e do carregamento**, carreta, cavalo, motorista, distribuidora e, em toda linha, posto, produto, quantidade > 0, valor unitário (o preço de compra do dia do pedido ou o digitado) e o **código igual ao cadastrado** para o posto naquela distribuidora. A regra está em `_validar_fechamento` (servidor) e em `validarCarga` (tela, que marca em vermelho e lista os erros) — mexer numa é mexer na outra. Ao fechar, grava o preço do dia em cada linha sem valor digitado, `fechado_em` e quem fechou. **Fechado não se altera** (campos desabilitados; o salvar devolve 409) e **pode ser reaberto** (`/reabrir`) **só enquanto não andou** (17/12/2026, `_motivo_nao_reabre`): estágio além de 1 · Lançado, QR Code anexado, comprovante ou marcado como pago travam a reabertura — o POST recusa com o motivo e, na tela, o botão fica apagado com "Não reabre: …". **Excluir só com a composição vazia** (servidor recusa; na tela o botão fica desabilitado enquanto houver linha) — e, portanto, só aberto. Na carga da migration, os nº 1 a 7 da EMP010 (com data de carregamento) nasceram fechados; os nº 8 e 9, abertos. A lista mostra a situação e avisa os abertos. **Lista de Montar** (17/12/2026): setas verdes ← → no mês/ano (o ano acompanha na virada), colunas **Estágio** ("em montagem" enquanto aberto) e **Finalizado** (um ✔ verde no estágio 7, em branco antes — não é checkbox — o estágio muda em Acompanhar) e uma caixa só, **Não finalizados**, que abre marcada; desmarcada mostra todos (`f=1` na URL diz que o formulário foi enviado). As datas do pedido e do carregamento, dentro da tela, também têm as setas (dia a dia, `andarData`, só enquanto editável). O rascunho por usuário (`logistica_carregamentos_rascunhos`) deixou de existir: o único que havia (nº 8) foi aplicado ao carregamento antes do DROP.
- **Selecionar Transportadora** (22/12/2026, `logistica_carregamentos.id_transportadora`, `migrations/transportadora_carregamentos.sql`): botão ao lado de + Novo Carregamento na lista de Montar. Escolhida a transportadora, a janela mostra só os carregamentos **não finalizados da tela** que são **dela (já marcados)** e os **sem nenhuma**; os de outra não aparecem (a nota diz quantos). Marcar põe, desmarcar tira — para passar de uma para outra, escolhe-se a dona, desmarca-se e grava. `POST /logistica/carregamentos/transportadora` (`ids` = marcados, `mostrados` = linhas visíveis) só preenche quem está sem e só limpa quem é da escolhida: nunca toca em carregamento de outra nem em finalizado. Inativa só aparece se tiver carregamento na tela, e só perde. O nome curto aparece na **última coluna** das listas de Montar, Acompanhar e Pagar (nas duas últimas, só para ver). Não é exigida para fechar.
- **Submenu Carregamentos** (16/12/2026, `menu_carregamentos`, `/logistica/carregamentos/menu`, `templates/logistica/menu_carregamentos.html`): o menu de Logística tem um botão **Carregamentos** no lugar de Montar Carregamentos e Informar Preço de Compra, que desceram para dentro dele. Sem permissão nova: o botão e o submenu abrem com `LOGISTICA/CARREGAMENTOS` ou `OPERACOES/INFORMAR_PRECO_COMPRA` (`_pode_preco_compra`). O Voltar da lista de carregamentos e o da tela de preço aberta pela Logística (`?origem=logistica`) levam ao submenu.
- **Acompanhar Carregamentos** (16/12/2026, `migrations/criar_estagios_carregamentos.sql`, `LOGISTICA/ACOMPANHAR_CARREGAMENTOS` 2015 — dada a quem já tem Montar Carregamentos por `migrations/conceder_acompanhar_carregamentos.sql`, re-executável: na EMP010, Jefferson Logística e Heloísa, além das IAs): terceiro botão do submenu Carregamentos, entre Montar e Informar Preço de Compra. É a **consulta**, mais o **estágio**, que não se confunde com a situação (ABERTO/FECHADO é da montagem). Os 8 estágios, nesta ordem: Lançado, **Impresso**, Pago, Liberado, Carregando, Em trânsito, Entregue, Finalizado (`ESTAGIOS_CARREGAMENTO`). **O código gravado não é a ordem**: Impresso entrou depois (22/12/2026, `migrations/estagio_impresso_carregamentos.sql`) com o código 8, e os demais seguem 1 a 7 (Pago = 2, Finalizado = 7); o número da tela é a posição (`pos_estagio`) — nunca comparar códigos com < ou >. Colunas `estagio` (default 1, CHECK 1–8), `estagio_em` (UTC), `id_usuario_estagio`, `nome_estagio` em `logistica_carregamentos`; histórico de cada mudança em `logistica_carregamentos_estagios` (de → para, quem, quando). Lista `/logistica/carregamentos/acompanhar`, com mês/ano (setas verdes ← →, que mantêm os filtros), filtro de estágio e a caixa **Não finalizados** (21/12/2026, como em Montar: abre marcada, `f=1` na URL diz que o formulário foi enviado; com um estágio escolhido vale só o estágio), e um seletor de estágio em cada linha. Acima dela, a contagem **em andamento** por estágio: fechados e não finalizados, de qualquer mês. Clicar na linha abre `/carregamentos/acompanhar/<id>`, que é a **mesma tela de Montar** (`_tela_carregamento(..., somente_leitura=True)`): tudo desabilitado, sem gravação automática, sem Fechar, Reabrir nem Excluir, só Imprimir. No topo fica a trilha dos estágios (clique muda) e o histórico. `POST /logistica/api/carregamentos/<id>/estagio` muda para a frente ou para trás, para corrigir. **Só aceita carregamento fechado** (409: aberto ainda está em montagem). Em Montar, a faixa do carregamento fechado mostra o estágio. Reabrir não mexe no estágio (e só é possível no estágio 1, sem QR nem pagamento).
- **Descarregos em Acompanhar** (31/12/2026, `descarregos_dos_carregamentos` em `services/compras_da_logistica_service.py`): última coluna da lista, só em Acompanhar (Pagar não tem): postos descarregados / postos e os que faltam, a partir dos descarregos lançados em Operações; o mouse abre posto × produto (e o clique, a mesma tabela numa janela no centro, sem sair da lista), com litros, data e o local quando descarregou em outro. O item do pedido casa com a compra pela mesma regra da conferência (`_conferir`); o posto só conta com todos os produtos dele descarregados, senão "(parcial)". Na mesma tela, pedido e carregamento, carreta e cavalo, QR Code e Texto ficam cada par numa coluna só, um em cima do outro.
- **Estágio automático pelos descarregos** (31/12/2026, `services/estagio_descarregos_service.py`): com algum descarrego lançado em Operações o carregamento passa sozinho a Em trânsito; com todos os postos descarregados, a Entregue (excluir um descarrego volta a Em trânsito). Roda dentro de `recalcular_status_compra`, na mesma transação do descarrego e num SAVEPOINT (falha nele não derruba o descarrego), e a abertura da lista de Acompanhar acerta o que escapou. **Com descarrego o pedido fica travado** (servidor): o estágio à mão só vai de Entregue para Finalizado e a transportadora não muda; sem nenhum descarrego a trava sai. QR Code e comprovante continuam podendo ser anexados. Finalizado nunca é tocado.
- **Quem mudou o estágio** (21/12/2026, `_anexar_estagios` / `_historicos_estagio_lista`, macro `templates/logistica/_estagio_historico.html`): nas listas de Montar, Acompanhar e Pagar, embaixo do estágio, "Nome em dd/mm às HHhMM" da última mudança; o mouse em cima abre a tabela de **todas** as mudanças (estágio, data e hora, quem), do mais antigo ao mais recente. O **1 · Lançado é o fechamento** (`fechado_em` / `nome_fechamento`), já que fechar não grava linha em `logistica_carregamentos_estagios`. Nada gravado a mais. **Finalizado só muda no mesmo dia** (hora local) em que foi finalizado (`_estagio_travado`, pelo `estagio_em`): depois disso o POST de estágio devolve 409, o seletor da lista e a trilha da tela ficam desabilitados com o aviso. Os 8 finalizados em 18/12/2026 já nasceram travados.
- **QR Code do pedido, por posto** (17/12/2026, `migrations/qrcode_carregamentos_por_filial.sql`): cada posto do carregamento tem o seu pedido na distribuidora e o seu QR Code — tabela `logistica_carregamentos_qrcodes` (um por carregamento × `cod_filial`, `texto` e/ou `imagem` no bucket `logistica-qrcodes`). **Cola-se dentro do carregamento**, não na lista: abrindo-o por Acompanhar (`_tela_carregamento(..., modo_qr="anexar")`), o **Resumo da carga** ganha **duas colunas** (21/12/2026, pedido do cliente): **QR Code** (a imagem) e **Texto (copia e cola)**, cada uma com o seu 📎 Anexar por posto e a sua janela, que cola, mostra e remove **só a sua parte** (`DELETE ...?parte=imagem|texto`; sem nenhuma das duas a linha sai); em Pagar a coluna do texto tem **📋 Copiar** direto. Antes era uma coluna só, com a janela abaixo que abre a janela onde se **cola da área de transferência** (Ctrl+V/⌘V em qualquer ponto, ou o botão "Colar", `navigator.clipboard.read`) a **imagem** e/ou o **texto** ("copia e cola"); cada colagem troca só a parte colada. Embaixo do resumo, **miniaturas** dos QR Codes colados (113 px ≈ 3 cm, nome do posto em cima; só texto vira um quadro "só o texto"), que ampliam num clique. Abrindo por Pagar (`modo_qr="ver"`): o mesmo, só **👁 Ver** + "Copiar texto", sem colar nem remover. Em Montar não aparece. `POST/DELETE /logistica/api/carregamentos/<id>/qrcode/<cod_filial>` (`ACOMPANHAR_CARREGAMENTOS`): **só carregamento fechado** (409) e **só posto que está na composição** (400); remover continua permitido. Nas listas de Acompanhar e Pagar são duas contagens, **QR Code** (postos com imagem / postos) e **Texto** (postos com o copia e cola / postos), verde completo, laranja parcial. Imagem até 5 MB (PNG/JPG/WEBP/GIF), **sempre reduzida antes de gravar** (`reduzir_imagem_colada` em `services/imagem.py`: QR Code vira PNG em tons de cinza com no máximo 700 px — o de 1254 px colado no nº 11 caiu de 655 KB para 86 KB, nítido; o comprovante vira JPEG de no máximo 1400 px, qualidade 72), texto até 5.000 caracteres; o arquivo antigo sai do Storage só depois do commit. **O QR antigo, um por carregamento** (`migrations/qrcode_carregamentos.sql`, colunas `qr_*` em `logistica_carregamentos`), ficou sem tela; só o nº 11 da EMP010 tinha um, sem dizer de que posto era. As colunas continuam contando para a trava de reabertura.
- **Pagar Carregamentos** (17/12/2026, `migrations/pagar_carregamentos.sql`, `LOGISTICA/PAGAR_CARREGAMENTOS` 2017 — concedida ao Jefferson Logística (57, em 17/12/2026) e ao Ronilton (89, `ronilton@lucena.com.br`, EMP010, criado em 17/12/2026 com `LOGISTICA/MENU` + esta; vê só Logística → Carregamentos → Pagar): quarto botão do submenu Carregamentos (verde), `/logistica/carregamentos/pagar`. É a **mesma tela** de Acompanhar (`acompanhar_carregamentos.html` com `modo="pagar"`, lista em `_lista_acompanhamento`): estágio só em texto, QR Code **só para ver** (imagem e texto, com "Copiar texto" para colar no banco) e a coluna **Pagamento**, onde se cola a **imagem do comprovante**. **Comprovante = pago**; sem ele, o **checkbox Pago** da mesma coluna marca pago assim mesmo (`pago_forcado`), e desmarcar volta a em aberto (com confirmação). Com comprovante, o checkbox fica **marcado e travado** — para desfazer, "Desfazer pagamento" na janela do comprovante. Pago = `comprovante_imagem IS NOT NULL OR pago_forcado` (`SQL_PAGO`), nunca coluna. Colunas `comprovante_imagem` (bucket `logistica-comprovantes`), `pago_forcado`, `pago_em`, `id_usuario_pago`, `nome_pago`. `POST/DELETE /api/carregamentos/<id>/pagamento`: **só carregamento fechado se paga** (409), e pagar um carregamento ainda no estágio 1 o leva ao **2 · Pago**, com linha no histórico de estágios. "Desfazer pagamento" volta a em aberto e **não** volta o estágio. Filtros: mês (com "Todos", o padrão) e ano, com as **setas verdes ← →** do matricial (antes do mês e depois do ano: com mês escolhido andam mês a mês e o ano acompanha na virada; com "Todos", ano a ano; mantêm as caixas), e as caixas **Em aberto** / **Pagos** (abre só com Em aberto). **Data do lançamento** (21/12/2026): filtro de caixinhas estilo Excel (Selecionar todas + hoje, ontem e anteontem, `DIAS_FILTRO_LANCAMENTO` = 3), que abre com **Selecionar todas marcada e as datas em branco** = sem filtro; marcar uma data desmarca "todas" e filtra só as datas marcadas (as três juntas também filtram); marcar "todas" ou desmarcar a última data volta a não filtrar. **Cada clique já filtra** (sem OK/Cancelar: a página recarrega com a caixa aberta, via `sessionStorage`) e clicar fora fecha; `dl=AAAA-MM-DD` repetido na URL, data fora das três é ignorada. Lançamento = o **fechamento** (`fechado_em` em hora local), o mesmo "1 · Lançado" do histórico de estágio. Com o filtro ligado, mês e ano não valem (ontem pode ser do mês anterior). A linha abre o carregamento só leitura por `/carregamentos/pagar/<id>`, para quem paga não precisar de Acompanhar. Em Acompanhar a coluna Pagamento aparece só para ver.
- **Comprovante por posto** (21/12/2026, `logistica_carregamentos_comprovantes`, `migrations/comprovantes_carregamentos_por_filial.sql`, RLS): o comprovante **saiu da lista de Pagar** e foi para **dentro do carregamento**, no Resumo da carga, coluna **Comprovante** ao lado de QR Code e Texto — 📎 Anexar abrindo por Pagar (`modo_comp="anexar"`, `POST/DELETE /api/carregamentos/<id>/comprovante/<cod_filial>`, `PAGAR_CARREGAMENTOS`), 👁 Ver abrindo por Acompanhar; miniaturas **Comprovantes** embaixo, depois das dos QR Codes. Botão **📎 Anexar comprovantes de uma vez**: cada colagem acrescenta um comprovante **sem posto** (`cod_filial` nulo, `POST /comprovante-geral`, `DELETE /comprovante-geral/<id>`). **Pago = nº de comprovantes (por posto + de uma vez) ≥ nº de postos** (3 postos e 3 comprovantes = pago), ou `pago_forcado` — `SQL_PAGO`, derivado, nunca coluna; ao ficar pago, um carregamento em 1 · Lançado vai a 2 · Pago (com histórico). Em cima do resumo, a situação ("Faltam 2 comprovantes (3 de 5): …" / "✅ Todos os comprovantes anexados") e, em Pagar, o checkbox **Pago sem comprovante** (o `pago_forcado` de antes, que os 17 carregamentos antigos da EMP010 já têm). Na lista de Pagar a coluna **Comprovantes** é só `n/postos` + "pago"/"faltam N". O comprovante do carregamento inteiro (`comprovante_imagem`) ficou sem tela — nenhum tinha sido colado. Comprovante trava a reabertura.
- **Comprovante em PDF** (22/12/2026, pedido do Ronilton): o comprovante, por posto ou de uma vez, aceita **imagem ou PDF** — colado, arrastado ou por "📁 Escolher arquivo" (de uma vez aceita vários). `_ler_comprovante` reconhece o PDF pelo conteúdo, não pelo tipo que o navegador manda, e o reduz por `preparar_pdf_reduzido` (até 20 MB; imagem até 5 MB). Sem coluna nova: PDF é o caminho terminado em `.pdf` (`pdf` no JSON), mostrado como 📄 com link, já que não abre em `<img>`. O QR Code continua só imagem e texto.
- **Imprimir Carregamentos** (22/12/2026, `migrations/imprimir_carregamentos.sql`, `/logistica/carregamentos/imprimir`): botão do submenu entre Montar e Acompanhar, sem permissão nova (abre com `CARREGAMENTOS` ou `ACOMPANHAR_CARREGAMENTOS`, `_pode_imprimir`). Lista do mês com setas, Não finalizados e caixinhas (Marcar todos); **Mostrar** abre em outra aba `/carregamentos/imprimir/folhas?ids=…` (`imprimir_carregamentos_folhas.html`, página própria, sem `base.html`), que **só mostra as folhas na tela** (pedido do cliente: não abre a impressora sozinha); a impressorinha no canto superior direito imprime ou salva em PDF. **Copiar imagem** embaixo de cada folha põe aquele carregamento na área de transferência como PNG; no alto, **Copiar todos** (uma imagem em duas colunas, bem separadas — a área de transferência só guarda uma imagem por vez) e **Copiar todos (imagens individuais)** (`copiarVarias`: nada de salvar no disco, pedido do cliente; no computador cada clique copia uma viagem e o botão passa à próxima — o Chrome só aceita uma imagem por vez na área de transferência, testado —; no celular abre o compartilhar com todas). Sem biblioteca: `foreignObject` + canvas no navegador, logos embutidos por `fetch`; o que a folha usa de CSS tem que estar no `<style>` da própria página. **Uma folha por carregamento**, uma embaixo da outra em A4 em pé (cada uma não se parte entre páginas), no modelo da planilha do Jefferson: faixa, logo da empresa e da transportadora, caminhão (cavalo), carreta, motorista, CPF, distribuidora, base, data (a do carregamento; sem ela, a do pedido), terminal (só se tiver), tipo de frete, resumo por posto e pedidos agrupados por posto × combustível com total por posto (`_montar_folha`, nada gravado). Aberto sai com o selo NÃO FECHADO. **Sem transportadora não imprime** (decisão do cliente): a lista abre com o aviso vermelho dos números que faltam, a caixinha deles fica desabilitada e o endpoint das folhas recusa. **Volumes por motorista / bloco** no fim da página (`_resumo_por_motorista`, nada gravado): uma linha por viagem (nº, motorista, caminhão, carreta) × litros de cada combustível que a empresa já carregou, com total; sai na impressão e tem o seu Copiar imagem, mas não entra nas imagens de Copiar todos. **Imprimir marca impresso**: imprimir (impressorinha ou Ctrl+P, no `afterprint`), copiar ou compartilhar chama `POST /api/carregamentos/impressos` — grava `impresso_em`/`nome_impresso` (última vez) e leva quem está em Lançado a **Impresso**, com histórico; quem já passou não volta de estágio, aberto não conta, só abrir a tela não marca. Reabrir limpa a marca. **Base, terminal e tipo de frete** são campos novos do cabeçalho do carregamento (não obrigatórios para fechar); os antigos foram preenchidos pelo que dizia a observação. **Identidade da empresa**: `empresas.logo` (bucket `logos-empresas`, reduzido por `reduzir_logo`) e `empresas.faixa_impressao` ("DEUS É FIEL" na EMP010) — sem tela, muda-se no banco; empresa sem logo sai com o nome, sem faixa sai sem ela.
- **Imprimir carregamento** (16/12/2026, substituiu "Imprimir resumo"): `montarImpressao()` monta a folha (`#folha-impressao`, movida para filha direta do `body`, que no `@media print` é a única coisa visível — sem isso o resto da tela gerava páginas em branco) com o **estado atual da tela**, salvo ou não: cabeçalho (distribuidora, datas, motorista + CPF, carreta + tanques, cavalo, transportadora + CNPJ, observação), composição com totais, resumo por posto (CNPJ, código, volume, valor a pagar), aviso de capacidade e linhas de assinatura (responsável e motorista). A4 deitado (`@page`), uma página para o carregamento típico; selo vermelho "CARREGAMENTO ABERTO — NÃO FECHADO" enquanto não estiver fechado; o título da página vira o nome sugerido do PDF ("Carregamento n9 - 16-12-2026"). PDF = "Salvar como PDF" na janela de impressão do navegador. Nada no servidor.
- **Conjunto carreta × cavalo × motorista aprendido** (16/12/2026, `_conjuntos_veiculo_motorista`): escolher um dos três sugere os outros dois do **carregamento fechado mais recente** (data do pedido, depois número) em que ele apareceu — sem histórico, não sugere; conjunto desfeito é substituído pelo do próximo carregamento fechado. Nada gravado: é lido dos carregamentos a cada abertura (carregamento aberto, em digitação, não ensina). Na tela (`sugerirConjunto`) só preenche campo vazio ou o que a própria sugestão preencheu (`dataset.auto`, fundo verde claro e dica "sugeridos pelo conjunto do carregamento nº N — pode alterar"); escolha feita à mão nunca é trocada, e sugestão que deixa de valer é limpa. Cadastro inativo (fora das opções) não é sugerido.
- **Valor unitário = preço do dia do pedido, alterável na linha** (16/12/2026; alteração liberada em 30/12/2026, pedido do cliente, `logistica_carregamentos_itens.preco_manual`, `migrations/preco_manual_carregamentos.sql`): nasce do preço de `precos_compra` **exatamente na data do pedido** (`_precos_na_data`, > 0; não herda de dia anterior) e pode ser digitado em qualquer linha do carregamento aberto; o total é recalculado e a linha fica amarela com "alterado · tabela 4,33". Digitado (`preco_manual`), não é trocado pela tabela ao mudar a data, reabrir a tela nem ao fechar; apagar o campo, digitar o próprio preço da tabela ou trocar o produto volta à tabela. Linha não digitada segue a tabela até fechar. Produto sem preço no dia só fecha com valor digitado. Nada volta para `precos_compra`. O botão "Informar Preço de Compra" (submenu Carregamentos) abre a **mesma** tela de Operações (`?origem=logistica`, que só troca o Voltar), com a mesma permissão `OPERACOES/INFORMAR_PRECO_COMPRA`.
- **Carga inicial EMP010** (`migrations/seed_logistica_emp010.sql`, 11/09/2026), tirada de 6 planilhas de carregamento de 10/09/2026: CNPJ de 18 filiais (faltam Bonito II, Conceição II, Coremas I e II, Santana), 6 carretas **só com a placa** (as planilhas não trazem a capacidade dos tanques), 6 cavalos e 6 motoristas com CPF. Os pedidos não foram carregados.
- **CNPJ dos postos** (16/12/2026, `migrations/cnpj_filiais_emp010.sql`): as 8 filiais da EMP010 que faltavam (Bonito II, Conceição II, Coremas I e II, Santana, Ribeira, Paratibe, Boqueirão) foram preenchidas da planilha do cliente; todas conferidas no dígito verificador. "João Pessoa - Jaguaribe" (47.295.980/0001-60) não tem filial. A EMP012 continua sem CNPJ em nenhuma filial.
- **Código do posto na distribuidora** (16/12/2026, confirmado pelo cliente): o `codigo` da composição é o código com que a distribuidora conhece o posto (Petrobahia: Bonito I = E7095). Cadastro `logistica_codigos_postos` (`migrations/criar_logistica_codigos_postos.sql`, único por empresa × distribuidora × posto) em **Configurações de Logística → Códigos dos Postos × Distribuidoras** (`/logistica/configuracoes/codigos-postos`, mesma permissão `CONFIGURACOES`): escolhe a distribuidora, digita o código de cada posto, o Salvar grava a distribuidora inteira e campo vazio apaga. Código igual em dois postos da mesma distribuidora não é barrado, mas a tela avisa em vermelho. Na composição do carregamento (`sugerirCodigo`) o código é preenchido ao escolher o posto e trocado ao mudar a distribuidora — só em campo vazio ou no que ele mesmo preencheu; digitado à mão não é sobrescrito. Carga EMP010: os 27 postos da Petrobahia. **Goiana e Bonito II têm o mesmo código, E7111** — confirmado pelo cliente em 16/12/2026; por isso a tela mostra o aviso de repetido nessa distribuidora, e está certo.
- **Integração com Operações pendente**: um dia o carregamento deve gerar as compras em `compras_combustiveis`. Hoje as duas coisas são independentes.

## Despesas (01/12/2026)

**Segundo botão** do menu de Logística (depois de Carregamentos, desde 22/12/2026), em **mostarda** (`#a67c00`, escuro o bastante para a letra branca), abrindo um menu próprio (`/logistica/despesas`, `templates/logistica/menu_despesas.html`) com Lançar, Consultar e Contas de Despesa. `migrations/criar_despesas_logistica.sql`, código na seção "DESPESAS" de `routes/logistica_routes.py`. Permissões (`LOGISTICA`): `MENU_DESPESAS` 2001, `LANCAR_DESPESAS` 2003, `CONSULTAR_DESPESAS` 2005, `CONTAS_DESPESAS` 2007 — as quatro concedidas só ao Jefferson Logística (57, EMP010), não ao Jefferson Rangel (`migrations/conceder_despesas_logistica_jefferson.sql`); a Thaís (51) só consulta (`MENU` + `MENU_DESPESAS` + `CONSULTAR_DESPESAS`, `migrations/conceder_consultar_despesas_thais.sql`); o menu abre com qualquer uma das quatro.

- **Contas fixas de 1 a 15** (`logistica_contas_despesas`, `CHECK numero BETWEEN 1 AND 15`, único por empresa): o número é a identidade, o nome é editável, não se inclui nem exclui — a que não se usa fica inativa. **Não há seed na migration**: `_garantir_contas_despesa` cria as 15 na primeira abertura de cada empresa, a partir de `CONTAS_DESPESAS_PADRAO` (lista do Jefferson: 1 Salário, 2 Diária, 3 Combustível, 4 Manutenção - Mão de Obra, 5 Manutenção - Peças, 6 Pneus, 7 Pedágios, 8 Gerais; 9–15 "Conta NN" inativas) e `DESCRITIVOS_PADRAO` (Combustível → Diesel S10/Diesel Comum/Arla; Mão de Obra → Manutenção Mão de Obra; Peças → Peças Carreta/Lubrificação; Pneus → Borracharia; Gerais → Extintor de Incêndio, Itens para o Motorista… — Arla e Lubrificação saíram de Gerais a pedido do cliente, `migrations/reorganizar_descritivos_despesas.sql`).
- **Descritivo** (`logistica_despesas_descritivos`): o detalhamento dentro da conta, cadastrado na mesma tela das contas. **Toda conta tem o descritivo genérico "Geral"**, **última opção** da lista (`DESCRITIVO_GERAL`, ordem 1000 — `migrations/descritivo_geral_contas_despesas.sql` pôs nas 15 da EMP010; empresa nova já nasce com ele), para nenhuma conta ficar sem opção. **Obrigatório quando a conta tem descritivo ativo** (servidor recusa, e recusa descritivo de outra conta). Usado em despesa não se exclui — inativa.
- **Lançar** (`/logistica/despesas/lancar?data=`): data com as setas verdes ← → (dia a dia) + grade no padrão Excel do dia, total no rodapé. "+ Lançar Despesa" abre a janela: data (vem do cabeçalho, editável; futura recusada), valor, motorista (obrigatório), cavalo, carreta, conta, descritivo, observação, anexos. **Cavalo e carreta são sugeridos** pelo último lançamento do motorista (`GET /logistica/api/despesas/sugestao`: a despesa mais recente com cavalo ou carreta e, sem nenhuma, o último carregamento); só preenche o que o usuário não mexeu. Gravação por `XMLHttpRequest` em `POST /logistica/despesas/salvar` (inclui e edita; na recusa a janela fica com tudo o que foi digitado, lição da Drenagem). ✎ edita, 🗑 exclui (com os anexos). Cadastro inativo some das opções do lançamento novo, mas continua na edição da despesa antiga. **Resumo do mês** (06/12/2026) acima da grade do dia: os dias do mês da data escolhida **que têm lançamento** (data, dia da semana, quantidade, total em R$), TOTAL DO MÊS no rodapé, o dia em tela destacado e cada linha abre aquele dia. Ao lado, **Resumo por conta** do mesmo mês (quantidade, total, %): clicar numa conta troca a grade de baixo pelos lançamentos **do mês inteiro** daquela conta, com a coluna Data — tem que fechar com a linha do quadro (a primeira versão recortava só o dia em tela e mostrava 8 de 19). `conta=<número>` na URL, mantido pelas setas, pela data, pelo gravar e pelo excluir; clicar de novo na conta, no ✕ do selo ou num dia do resumo dos dias tira o filtro. O resumo dos dias não é filtrado. Grade do dia sem limite de largura, com Editar/Excluir no fim e o Valor logo depois de Paga por. Calculado na consulta, nada gravado.
- **Paga por** (`paga_por`, `migrations/paga_por_despesas_logistica.sql`): seletor obrigatório Motorista / Empresa, logo antes de "Onde foi feita" — lista em `PAGA_POR_DESPESA`, que valida o POST e monta o seletor. Coluna nas grades, filtro e resumo "Por quem pagou" na Consulta (o que o motorista pagou do bolso é o que a empresa lhe deve).
- **Onde foi feita** (`migrations/local_despesas_logistica.sql` + `transportadora_propria_despesas_logistica.sql`): seletor de **posto** (`cod_filial`, todos os postos da empresa — Logística serve a rede inteira, não recorta por `usuarios_filiais`) e, ao lado, os checkboxes **Transportadora própria** (`transportadora_propria`, 02/12/2026) e **Fornecedor externo** (`fornecedor_externo`). **Exatamente uma das três**: marcar um checkbox desmarca o outro e limpa e trava o posto; escolher o posto desmarca os dois. O servidor recusa nenhuma e recusa mais de uma (não escolhe por palpite), e `ck_logistica_despesas_local` barra no banco. Coluna "Local" nas duas grades e filtro de local (posto, transportadora ou externo) na Consulta.
- **Anexos** (`logistica_despesas_arquivos`, bucket `logistica-despesas`): **obrigatório pelo menos um** quando a conta **e** o descritivo estão marcados em **Obriga anexo** (`exige_anexo` em `logistica_contas_despesas` e `logistica_despesas_descritivos`, checkbox em Contas de Despesa, `migrations/exige_anexo_contas_despesas.sql`, 02/12/2026); desmarcado em qualquer um dos dois, o anexo é opcional. Tudo nasce marcado, menos a conta 2 (Diária) e os descritivos dela (`CONTAS_SEM_ANEXO_PADRAO`). A regra está no servidor e repetida em `exigeAnexo()` da tela, que troca o rótulo obrigatório/opcional — recusado no servidor, e na edição contam os que ficam mais os que chegam (tirar o último anexo sem pôr outro é recusado). Foto (câmera ou galeria) ou **PDF**, quantos quiser, cada escolha no seu próprio `<input>` (padrão da Drenagem). **Sempre reduzidos** (o checkbox "Reduzir a resolução", que deixava enviar o original, saiu em 17/12/2026 — regra de imagem do sistema; até ali as 164 imagens gravadas tinham média de 130 KB e máximo de 355 KB, nenhuma original): foto por `preparar_foto_reduzida(..., carimbar=False)` — sem a faixa de data, que cobriria o rodapé do cupom; PDF por `services/pdf_reducao.py`, que **regrava cada página como JPEG a 130 dpi** usando o `pypdfium2` que já vem com o `pdfplumber` (sem dependência nova nem ghostscript; o texto deixa de ser selecionável). Página a página e com o JPEG embutido sem redecodificar, para não estourar a memória do Render; mais de 40 páginas, falha ou resultado maior → sobe o original. Teste: foto 8,8 MB → 394 KB, PDF escaneado de 21 MB → 1 MB. `tamanho_original_bytes` guarda o tamanho antes da redução (PDF). Storage só é apagado **depois do commit**. **Sem retenção**: comprovante fica para sempre.
- **Consultar** (`/logistica/despesas/consultar`): mês/ano com as setas do matricial (mês "Todos" vê o ano; sem filtro na URL abre no último mês com despesa) + motorista, cavalo, carreta e conta. Totais, resumo **por conta** (com %) e **por motorista**, e os lançamentos agrupados por dia com subtotal, cada dia com link para o lançamento. Foto abre ampliada; PDF em outra aba. Tudo calculado, nada gravado. **Período por datas** (06/12/2026): embaixo do mês/ano, Data inicial e Data final já sugeridas com o mês escolhido (ou o ano, com mês "Todos") + Filtrar e Limpar. Mexer numa data apaga visualmente o mês/ano e passa a valer o período (`periodo=1&de=&ate=` na URL — sem o `periodo=1` as datas são ignoradas, senão qualquer troca de filtro viraria período sem pedir). O período fica preso em todo filtro e clique; sai no **Limpar** (volta ao mês, mantendo os outros filtros) ou ao mexer no mês/ano/setas. **Conta e motorista clicáveis** (nos quadros Por conta e Por motorista e nas células da grade): filtram, somando-se aos demais filtros; clicar de novo tira (`url_com`/`url_alternar` na rota). Grade de lançamentos sem limite de largura; a Observação fica estreita (260px, uma linha, reticências) e mostra o texto inteiro ao passar o mouse (`title`).
- **Aprovação** (06/12/2026, `migrations/aprovacao_despesas_logistica.sql`): colunas `aprovada`, `aprovada_em` (UTC, convertida por `_utc_para_br`), `id_usuario_aprovou`, `nome_aprovou` em `logistica_despesas`. Quem aprova é quem tem `LOGISTICA/APROVAR_DESPESAS` 2008 — sem tabela de aprovadores à parte. Em Consultar Despesas, caixinha no começo de cada linha, habilitada só para aprovador (`POST /logistica/despesas/<id>/aprovar`, JSON, grava na hora); linha aprovada fica verde, o mouse mostra quem e quando, e os cartões **Aprovadas** e **Valor aprovado** acompanham. Quem não aprova vê só o ✔. **Despesa aprovada não se altera nem se exclui** (trava no salvar e no excluir, 403, não só na tela; no Lançar a linha mostra ✔ e "Aprovada" no lugar de Editar/Excluir) — para corrigir, quem aprovou tira a aprovação. Tela **Aprovadores** no menu de Despesas (`/logistica/despesas/aprovadores`, `APROVADORES_DESPESAS` 2009, não concedida — só superusuário, para quem lança não escolher quem aprova): um checkbox por usuário da empresa que liga/desliga a permissão; marcar também dá `MENU` + `MENU_DESPESAS` + `CONSULTAR_DESPESAS`. Aprovadora na EMP010: Thaís (51).

---

# Módulo Suprimentos

Botão 📦 no menu principal, entre Logística e Compliance (22/12/2026). `routes/suprimentos_routes.py` (prefixo `/suprimentos`), templates em `templates/suprimentos/`, `migrations/criar_modulo_suprimentos.sql`. Permissões `SUPRIMENTOS/MENU` 2200 e `USO_CONSUMO` 2210. **As cinco permissões de Uso e Consumo (com o menu) foram concedidas à Heloísa** (32, EMP010, `migrations/conceder_suprimentos_heloisa.sql`, 22/12/2026); a mais ninguém. Primeira opção: **Uso e Consumo** (`/suprimentos/uso-consumo`), um submenu.

- **Orçamento** (`/suprimentos/uso-consumo/orcamento`, `ORCAMENTO_USO_CONSUMO` 2220; `suprimentos_orcamentos`, `migrations/criar_suprimentos_orcamentos.sql`, única por empresa/filial/ano/mês): mês/ano com as setas verdes, uma linha por posto com **Limite de gasto** e **Delimitadores** (texto livre com as regras do posto: "faz café 2x ao dia"). Limite nulo = ainda não definido (Goiana, "limite a combinar"); os dois em branco apagam a linha. Grava o mês inteiro no botão; POST sem mês/ano é recusado, posto que não veio no formulário fica como está e um valor inválido não grava nada. "Copiar <mês anterior> nos campos vazios" para abrir mês novo.
- Carga EMP010 de 09 a 12/2026 da planilha `USO E CONSUMO.xlsx` (24 postos, R$ 13.600,00/mês). A ordem da planilha **não** é a do cadastro (Ipaumirim é a 9ª lá e filial 22 aqui): casar pelo nome. Em novembro a coluna Observações comenta o gasto, não a regra; os delimitadores vieram dos outros meses.
- **Lançamento de Compras** (`/suprimentos/uso-consumo/compras`, `COMPRAS_USO_CONSUMO` 2230; `suprimentos_compras`, `migrations/criar_suprimentos_compras.sql`): várias compras por posto (data, posto, valor, observações), incluir/editar/excluir pelo id, data futura recusada, sem recorte por `usuarios_filiais`. **O saldo de cada linha obedece à data, não à ordem de digitação** (pedido do cliente): limite do mês − compras do posto até aquela data (no mesmo dia, até aquele `id`), em janela SQL, nunca gravado. Compra posterior não muda o saldo das anteriores; compra inserida no meio recalcula só as seguintes. Ao digitar, `GET .../compras/saldo` mostra limite, gasto até a data, saldo disponível e o saldo depois da compra. A data do lançamento tem setas discretas, sem fundo verde: **↑ à esquerda volta um dia, ↓ à direita avança** (pedido do cliente); a data usada fica para o próximo lançamento. As mesmas setas estão em cada linha do grid e mudam a data da compra (`POST .../compras/<id>/data`): cliques seguidos viram uma gravação só, 0,9 s depois do último, e só os quadros (`#blocos`) são relidos, sem perder o que está digitado. Passar do limite não é barrado, só fica em vermelho; posto sem orçamento mostra "sem limite". Embaixo das compras, a dois dedos, a tabelinha em vermelho dos postos ativos **sem compra no mês** (`sem_compra`; mês futuro não cobra). Ao lado, a situação de cada posto no mês (limite, gasto, saldo, %), clicável como filtro.
- **Aberto aos gerentes, só na própria filial** (22/12/2026): Compras e Relatório Anual se recortam por `usuarios_filiais` (`_filiais_do_usuario`, `SQL_FILIAIS`), na consulta e em toda gravação (salvar, data, excluir, saldo, lançamentos do relatório); superusuário vê todas, a Heloísa também, por ter todas as filiais. Quem tem uma filial só não vê seletor. As telas dizem "Filial", não "Posto". O gerente vê limite e saldo da filial dele no lançamento, mas não a tela Orçamento. A telinha **Fornecedores** passou a exigir `ORCAMENTO_USO_CONSUMO` (mexe nas sugestões da empresa toda), e as sugestões são só dos fornecedores já usados nas filiais do usuário. Acesso dos `medicoesNN`: `migrations/conceder_uso_consumo_gerentes_lucena.sql` (MENU, USO_CONSUMO, COMPRAS e RELATORIO_ANUAL; re-executável) — **rodar só depois de publicar o recorte**, senão eles veem todos os postos.
- **Aprovação da compra** (22/12/2026, `suprimentos_compras.aprovacao`, `migrations/aprovacao_compras_uso_consumo.sql`): texto livre no lançamento, já preenchido com "Pré-aprovado pelo orçamento" (`APROVACAO_PADRAO`); apaga-se e escreve-se outro ("Aprovado por Tiago"). É só registro: não trava nada, em branco é aceito, e as compras anteriores ficaram em branco. Na lista o padrão sai em cinza e o resto em destaque; aparece também na janela do Relatório Anual.
- **Notinha da compra** (22/12/2026, `arquivo_nota` / `nome_nota` / `nota_em` em `suprimentos_compras`, `migrations/notas_compras_uso_consumo.sql`): foto ou PDF, colada, arrastada, fotografada ou escolhida, uma por compra, sempre reduzida (`_subir_nota`, bucket `suprimentos-notas`). Opcional: sem ela a tela pergunta, e dá para anexar depois (📎 na lista) ou trocar no Editar. **Guardada 6 meses** a partir de quando foi anexada (`_tirar_notas_vencidas`, a cada compra gravada, até 20 por vez); a compra fica e a lista diz "apagada (6 meses)". O quadro da nota é o componente `templates/suprimentos/_zona_nota.html`, o mesmo de Registrar Recebimentos.
- **Fornecedor da compra** (22/12/2026, `suprimentos_fornecedores`, `migrations/criar_suprimentos_fornecedores.sql`): campo curto e opcional, digitado com sugestão embaixo (sem acento, pelo começo do nome ou de uma palavra dele, até 8). O cadastro se forma sozinho ao gravar a compra; a identidade é a `chave` (sem acento, maiúsculas, sem espaço duplo), e vale a grafia da primeira vez. Só se sugere quem tem compra: nome errado, corrigido na compra, some das sugestões. Sem cadastro nem edição: o botão **Fornecedores** do lançamento abre uma telinha (`/suprimentos/uso-consumo/fornecedores`) só com Excluir, que grava `ativo = false` — para de sugerir, e as compras antigas mantêm o nome. Usado de novo numa compra, volta sozinho; editar uma compra antiga dele não o traz de volta.
- **Relatório Anual** (`/suprimentos/uso-consumo/relatorio-anual`, `RELATORIO_ANUAL_USO_CONSUMO` 2240, `migrations/permissao_relatorio_anual_uso_consumo.sql`): ano com setas, postos nas linhas, meses nas colunas, total do mês embaixo e do ano à direita — soma dos lançamentos. Vermelho = passou do limite do mês; nome do posto e total do ano, quando a soma do ano passa da soma dos limites **até o mês atual** (limite de mês futuro esconderia o estouro). Dentro do limite = verde; sem limite = preto. Só a letra tem cor, nunca o fundo (pedido do cliente). O mouse em cima mostra o valor orçado; **o clique abre uma janela com os lançamentos que formam o número** (`GET .../relatorio-anual/lancamentos`, também nos totais do mês e do ano) — não leva à tela de lançamentos (pedido do cliente). Nada gravado.
- Carga do realizado da EMP010 (`migrations/seed_suprimentos_compras_emp010.sql`, não duplica): a planilha só tem o total por posto e mês, então é **um lançamento por posto no último dia do mês**, com "Total do mês (planilha)" na observação — 09/2026 R$ 14.176,56, 10/2026 R$ 16.166,60, 11/2026 R$ 13.414,03.

**Lubrificantes** (`/suprimentos/lubrificantes`, `LUBRIFICANTES` 2300, **as quatro opções concedidas à Heloísa** na EMP010 por `migrations/conceder_lubrificantes_heloisa.sql`, `migrations/permissao_lubrificantes.sql` + `criar_suprimentos_lubrificantes_compras.sql`): botão ao lado de Uso e Consumo, abre um menu com **Lançamento de Compras** (`/lubrificantes/compras`, `COMPRAS_LUBRIFICANTES` 2310) e **Relatório Anual** (`/lubrificantes/relatorio-anual`, `RELATORIO_ANUAL_LUBRIFICANTES` 2320). Entre os dois, **Registrar Recebimentos** (`/lubrificantes/recebimentos`, `RECEBIMENTOS_LUBRIFICANTES` 2315, `suprimentos_lubrificantes_recebimentos`, `migrations/criar_suprimentos_lubrificantes_recebimentos.sql`): data com as setas verdes (futura recusada), os pedidos pendentes de qualquer mês com caixinha, valor da nota (sugere a soma dos pedidos) e a nota fiscal, foto ou PDF, **sempre reduzida** (JPEG ≤ 1400 px ou PDF a 130 dpi, bucket `suprimentos-notas`), **colada (Ctrl+V em qualquer ponto) ou arrastada**, como no QR Code — escolher arquivo é só um link discreto (pedido do cliente) —, que pode ser anexada depois. Uma nota = um posto + um fornecedor, com um ou mais pedidos (`suprimentos_lubrificantes_compras.id_recebimento`); registrar põe a data como entrega. Compra recebida não se exclui nem muda posto, fornecedor ou entrega sem **Desfazer** o recebimento, que a devolve aos pendentes sem data. O valor da nota não altera o do pedido: o Relatório Anual soma os pedidos. O relatório é o mesmo template do de Uso e Consumo (`relatorio_anual.html`, `com_limite=False`: sem cores; o mouse mostra a quantidade e o clique abre as compras), pelo mês da data da compra. O lançamento segue o modelo da planilha `COMPRAS_LUBRIFICANTE.xlsx` (sem limite nem estoque). Uma linha por produto comprado: posto, data da compra (futura recusada; setas ↑ ↓ também no grid), data da entrega (nunca antes da compra; em branco ou futura = **entrega pendente**), fornecedor, produto, marca, quantidade, unitário, total, observação. Só o **total** é gravado: digita-se o unitário ou o total e o outro é calculado. Depois de lançar, datas, posto e fornecedor ficam no formulário (a mesma compra tem vários produtos). Filtro mês (pela data da compra) + posto, ou **Só entregas pendentes** (de todos os meses); resumo por posto embaixo.
- **Fornecedor, produto e marca são cadastros dinâmicos** (`suprimentos_lubrificantes_cadastros`, por `tipo`; identidade = `chave` sem acento/maiúsculas): nome que não existe devolve 409 `novos` e a tela pergunta se quer incluir — nada é gravado antes do sim (`incluir_<campo>`). A setinha ▾ do campo abre a lista com **Alterar** (vale em todas as compras; se já existe outro com o nome novo, pergunta e **junta** os dois) e **Excluir**, este só em nome **sem compra** (recusado também no servidor). Os três ícones ao lado do filtro (🚚 fornecedores, 🛢️ produtos, 🏷️ marcas) abrem a telinha do cadastro inteiro — nome, nº de compras, Alterar, Excluir — com as mesmas regras. São separados dos fornecedores de Uso e Consumo.
- Carga da planilha (`migrations/seed_lubrificantes_compras_emp010.sql`, não duplica, `nome_usuario = 'Planilha'`): 30 compras, R$ 54.543,67, de 27/10 a 17/12/2026. SJ Egito (100 un. × 75 ≠ 3.750) e Ipaumirim 17/12 (200 un., talvez a soma de duas) entraram como na planilha, com "Conferir" na observação.

---

# Módulo Indústria

Botão 🏭 no menu principal, entre Suprimentos e Compliance (22/12/2026). `routes/industria_routes.py` (prefixo `/industria`), `templates/industria/`, `migrations/criar_modulo_industria.sql`. Permissões `INDUSTRIA/MENU` 2400 e `RESULTADO` 2410, não concedidas.

- **Resultado** (`/industria/resultado`): um ou **vários meses do ano somados num resultado só** (caixinhas com Selecionar todos, `mes` repetido na URL; filtra sozinho 0,7 s depois do último clique; setas mês a mês ou, com vários, os mesmos meses do ano vizinho; mês com só um lado da conta importado é avisado e o rateio por tipo é feito sobre o período inteiro, não mês a mês), Faturamento − Custo do produto − Despesas − Saídas não operacionais = Resultado, em **Valor** e **Por peça**, abertas como no matricial: uma coluna por filial da indústria e o TOTAL **no fim** (pedido do cliente). Por peça divide sempre pelas peças da indústria inteira, para as filiais somarem o total (a Utitextil não tem peças). Sem subtotal nem percentual (pedido do cliente). Faturamento e peças: `moda_faturamento_itens`; custos: `lancamentos`, grupos 3, 4 e 5, com o sinal do fluxo de caixa. **Tudo só das filiais marcadas como Indústria**, sem as lojas: `filiais.industria` (`migrations/adicionar_industria_filiais.sql`), checkbox em Configurações → Filiais que só aparece em empresa de moda. Na MUB, Fábrica (1) e Utitextil (2). Nov/26 = +20.063,08 (Fábrica +388.136,84, Utitextil −368.073,76; com as lojas daria −93.432,55). Dividendos (grupo 6) e transferências (7) ficam fora; havendo dividendos no mês, a tela avisa. Nada gravado.
- **Por tipo de venda**, embaixo do Resultado (`_resultado_por_tipo`, **rateio experimental** pedido pelo cliente): a mesma conta em Private Label, Facção e Produto Próprio. O grupo 3 inteiro se divide entre Private Label e Produto Próprio (a facção não tem custo de produto); despesas e saídas não operacionais entre os três. **Tudo pela quantidade de peças**, nunca pelo faturamento (decisão do cliente, 22/12/2026: pelo faturamento a facção, com o triplo das peças, ficava com despesa parecida com a do private label). Aqui o por peça divide pelas peças do próprio tipo.
- O filtro de filiais em caixinhas do Faturamento Moda é o componente `templates/components/filtro_filiais.html`; o de meses, usado ali e no Resultado, é `templates/components/filtro_meses.html`.

---

# Módulo Vistorias

Menu com quatro opções: **Programar Vistorias**, **Executar Vistorias**, **Consultar Vistorias** e **Configurar Checklists**. Programar e executar eram a **mesma** tela (`/vistorias/executar` fazia as duas coisas); foram separadas em 13/08/2026.

- **Programar Vistorias** (`GET/POST /vistorias/programar`, permissão `VISTORIAS/PROGRAMAR_VISTORIAS` 940 — `migrations/permissao_programar_vistorias.sql`, sem conceder a ninguém, só bypass de superusuário). Enxerga a **empresa inteira**. Filtro de ano/mês/filial/checklist/status + grid; a inclusão é uma **linha nova dentro do próprio bloco** (botão "+ Nova Vistoria" revela a linha), no padrão de `saldos_contas_bancarias.html`. Criar a vistoria copia os itens do checklist para `vistorias_execucao_itens` e volta para a lista — não abre mais o questionário. Excluir vistoria (nota zero) também mora aqui.
- **Executar Vistorias** (`GET /vistorias/executar`, `EXECUTAR_VISTORIAS`) é só lista: as vistorias já programadas **das filiais do usuário** (`usuarios_filiais`, via `cod_filiais_vistorias_usuario`; superusuário vê todas), com botão ▶ Executar que abre `preencher_vistoria`. Sem vínculo de filial a tela avisa e não lista nada.
- A trava de filial não é só visual: vale em `preencher_vistoria`, `alterar_status_vistoria` e no ajax `salvar-ajax` (403).
- **Relatório da vistoria** (`vistorias_execucoes.relatorio text`, `migrations/adicionar_relatorio_vistorias.sql`, 08/10/2026): texto livre no fim de `preencher_vistoria.html`, campo de 20 linhas, botões Salvar / Colar / Copiar tudo. **Não grava por tecla** — só no botão (ou Ctrl+S no campo) via `POST /vistorias/execucao/<id>/relatorio`, e também no "Salvar Vistoria" do topo (só se o campo veio no formulário). Aviso "● Alterações não salvas" e `beforeunload` ao sair com texto pendente. Vistoria `FINALIZADA`: campo só leitura e o endpoint recusa (403). Aparece também em `visualizar_vistoria.html`.
- **Acompanhamento de Notas** (`GET /vistorias/acompanhamento-notas`, `templates/acompanhamento_notas.html`, `VISTORIAS/ACOMPANHAMENTO_NOTAS` 950 — `migrations/permissao_acompanhamento_notas_vistorias.sql`, não concedida): o par do Acompanhamento de Metas. Filtro mês/ano/posto, três leituras: **mês** → uma linha por posto, da maior nota para a menor, sem vistoria no fim com "NÃO VISTORIADO" em vermelho; **ano todo** → postos × jan–dez + média do ano (ordenado por ela), mapa de calor por coluna e outro na média; **um posto** → jan–dez daquele posto (o mês é ignorado). Média geral só dos vistoriados. **Só vistoria `FINALIZADA` tem nota** (ranking e médias). `ABERTA` com algum item respondido (SIM/NÃO) aparece em amarelo, "EM VISTORIA desde" a `data_vistoria`, **fora de qualquer estatística** — a data de início não sai dos itens, cujo `atualizado_em` é só a última gravação. `ABERTA` sem nada respondido = não vistoriado (nasce com nota zero e entraria como 0,00). Mais de uma finalizada no mês: vale a **mais recente**, com "(n)" ao lado; finalizada no mês esconde a aberta. Postos = os de `cod_filiais_vistorias_usuario`, como em Consultar. Mapa `cor_excel_51`. Nada gravado.
- **Acompanhamento de Notas Anual** (`GET /vistorias/acompanhamento-notas/anual`, `templates/acompanhamento_notas_anual.html`, mesma permissão `ACOMPANHAMENTO_NOTAS`): matricial no desenho do painel de Vendas — filtro só de ano, jan–dez nas linhas, postos nas colunas (estreitas, número + nome no cabeçalho), MÊS e MÉDIA congelados. **Dois mapas de calor que não se misturam**: um único para todas as células de posto (o ano inteiro junto) e outro só na coluna MÉDIA (média da rede no mês). Rodapé MÉDIA ANO por posto; a média geral é a média dessas médias (fecha com o modo "ano todo" da tela mensal). Mesmas regras de finalizada / em vistoria, via `_vistorias_respondidas_do_ano`.
- **Notas a Prazo** (`GET/POST /vistorias/execucao/<id>/notas-prazo`, `templates/vistorias_notas_prazo.html`, `vistorias_notas_prazo` — `migrations/criar_vistorias_notas_prazo.sql`, 08/10/2026): segundo botão da lista de Executar Vistorias, ao lado de **✅ Checklist** (que era "▶ Executar"). Transcreve a planilha "CONFERÊNCIA GERAL - POCINHOS": uma linha por cliente (prefeitura entra como cliente, sem campo de grupo) com soma das notas físicas × sistema × observação; diferença (`notas − sistema`) e totais **calculados, nunca gravados**. O campo de valor aceita **soma digitada** como a fórmula da planilha (`309,40+278,60`), guardada em `composicao_*` — mostrada ao entrar no campo, o resultado ao sair. A regra de número está duplicada em `valor_digitado` (Python) e `valorDigitado` (JS) — mexer nas duas. **Resumo por cliente** embaixo só aparece quando algum cliente se repete (agrupado por nome em maiúsculas). **Gravação automática** (pedido do cliente: são muitas notas e o usuário esqueceria o botão): 1,2 s depois de parar de digitar e na saída de cada campo, mandando a lista inteira, que o servidor reescreve numa transação. **Uma gravação de cada vez** no JS (o que muda durante uma vai na seguinte) e `SELECT ... FOR UPDATE` na vistoria no servidor — sem a trava, duas gravações simultâneas (a da saída da página com `keepalive`, ou duas abas) apagariam a mesma lista e ambas inseririam. Linha sem cliente não é gravada; valor incompleto (`309,40+`) segura a gravação até terminar. Sem `linhas` no corpo é recusado (POST vazio não apaga), e uma linha inválida não grava nada. Mesmas travas do checklist: filial do usuário, finalizada ou fora do período (`pode_editar_vistoria_data`) → somente leitura e 403.
- **Executor** deixou de ser quem cria: `vistorias_execucoes.id_usuario_executor` / `nome_executor` nascem nulos e são gravados (`COALESCE`) no primeiro save de quem preenche.

---

# Módulo RH

## Abastecimentos → foi para Performances (13/08/2026)

Importar e Consultar Abastecimentos saíram do menu de RH e viraram o submenu **Performance em Abastecimentos** (`GET /performances/abastecimentos/menu`, `templates/menu_performance_abastecimentos.html`), ao lado de Avaliações de Funcionários e Performance de Gerentes.

As telas continuam nas mesmas URLs (`/rh/abastecimentos/importar` e `/consultar`, em `routes/rh_routes.py`). O "← Voltar" e o redirect por falta de permissão apontam para o menu novo.

**As permissões acompanharam o menu em 02/09/2026** (`migrations/mover_abastecimentos_para_performances.sql`): saíram de `RH` e viraram `PERFORMANCES/MENU_ABASTECIMENTOS` 1160, `PERFORMANCES/IMPORTAR_ABASTECIMENTOS` 1170 e `PERFORMANCES/CONSULTAR_ABASTECIMENTOS` 1180. Ficavam listadas em RH, onde ninguém mais as procurava. `usuarios_permissoes` guarda `sistema`/`opcao` como **texto**, então a migration atualiza as 13 concessões junto — sem isso todo mundo perderia o acesso. O submenu abre com `MENU_ABASTECIMENTOS` **ou** com qualquer uma das duas de dentro, para quem já tinha acesso às telas não precisar da permissão nova.

**Importação: um mês por arquivo.** O relatório de origem vem com linhas soltas de outros meses (datas quebradas, lançamentos atrasados). Como a gravação apaga o mês antes de inserir, meia dúzia de linhas perdidas de julho dentro do arquivo de agosto apagava **julho inteiro** — foi o que aconteceu em 02/09/2026 na EMP010 (6.639 registros perdidos). Agora a importação conta as linhas por competência, elege o **mês predominante**, e quando o arquivo tem mais de um mês pede confirmação antes de gravar qualquer coisa, dizendo o que será desprezado. Confirmado, só o mês predominante é apagado e reinserido; as demais linhas são descartadas. Entre a pergunta e a confirmação o arquivo fica guardado num temporário (`PASTA_TMP_ABASTECIMENTOS` + token), para não pedir o upload de novo.

**Dias trabalhados** na consulta: datas distintas com abastecimento (`COUNT(DISTINCT data_abastecimento)`), por funcionário. Nos totais de filial e geral **não é a soma** dos dias dos funcionários — é a contagem de datas distintas, porque todos trabalham nos mesmos dias. Calculado na consulta, nunca persistido.

## Funções (descrição livre)

Cadastro independente — **sem vínculo** com funcionário ou cargo, só título + texto livre. Tabela `rh_funcoes` (`migrations/criar_tabela_rh_funcoes.sql`). Permissões: `RH/FUNCOES` (1070) e `RH/CONSULTAR_FUNCOES` (1080).

- `GET/POST /rh/funcoes` — cadastrar, e lista expansível com edição embutida (título, descrição, ativo)
- `POST /rh/funcoes/<id>/editar`
- `GET /rh/funcoes/consultar` — busca por palavra no título ou no texto

Carregadas as funções de Adriele, Heloísa, Suênia e Vitória (EMP010) a partir dos .docx originais. O da Vitória era uma **foto de papel manuscrito** dentro do .docx, transcrita à mão.

Acesso concedido na EMP010: `CONSULTAR_FUNCOES` + `RH/MENU` para todos os 31 usuários ativos; `FUNCOES` (cadastro) só para Jayane (`jayane@lucena.com.br`, id 62) e superusuário.

## Menu do RH (01/12/2026)

Menu principal do RH: **Funcionários**, Avaliações, Escalas, **Fardamentos**, Configuração de RH. Funcionários virou submenu (`/rh/funcionarios/menu`, `templates/menu_rh_funcionarios.html`) com Cadastrar/Consultar Funcionários, Cadastrar Movimentações e Cadastrar/Consultar Funções — sem permissão nova: o botão aparece com **qualquer uma** das cinco (`CHAVES_MENU_FUNCIONARIOS`), e o Voltar dessas telas aponta para o submenu. Como todo usuário da EMP010 tem `CONSULTAR_FUNCOES`, todos veem o botão Funcionários.

## Cadastro de Funcionários — lotação, cargo e admissão (06/12/2026)

`routes/rh_routes.py`, seção "FUNCIONÁRIOS"; `migrations/funcionarios_unidades_administrativas.sql`.

- **Lotação = posto ou unidade administrativa** (Administrativo, Motoristas — as mesmas `unidades_administrativas` de Fardamentos): coluna `funcionarios.id_unidade_administrativa`, com `ck_funcionarios_lotacao` (no máximo uma das duas; as duas nulas ainda valem para cadastro antigo sem lotação). Em `funcionarios_movimentacoes`, `id_unidade_origem` / `id_unidade_destino`, com o mesmo CHECK de cada lado. Na tela a lotação é a chave `F<cod_filial>` / `U<id>` (`_lotacoes_empresa`, `_ler_lotacao`), unidades primeiro; o RH enxerga a empresa inteira (inclusive todas as unidades — aqui não vale a autorização por unidade de Fardamentos). Controles que leem `funcionarios.cod_filial` (avaliações etc.) simplesmente não veem quem está numa unidade.
- **Cadastrar** pede nome, e-mail, matrícula (opcional), **filial, cargo e data de admissão** (obrigatórios) e grava, na mesma transação, o movimento `ADMISSAO`. Recusa volta com o digitado.
- **Editar**: nome, e-mail e matrícula sempre; filial, cargo e admissão **só no dia do cadastro** (`criado_em` em UTC convertido para Recife, `SQL_PRIMEIRO_DIA`), e só se ainda não houver outro movimento além da admissão — o movimento `ADMISSAO` é corrigido junto. Depois disso, a tela mostra os três como texto e o servidor recusa mudança (não só a tela).
- **Movimentações**: Transferência aceita unidade como destino. **Admissão continua lá só para quem ainda não tem data de admissão** (os cadastros antigos — a EMP012 inteira, por exemplo); com data, é recusada no servidor e a opção fica desabilitada na tela. Consequência: hoje não há readmissão de demitido.
- As três telas (cadastro, movimentações, consulta) não renderizavam flash — todo erro e todo "salvo" era calado até 06/12/2026.

## Fardamentos (01/12/2026)

`routes/rh_fardamentos_routes.py` (rotas no blueprint de RH, importado no fim de `rh_routes.py`), templates em `templates/fardamentos/`, `migrations/criar_fardamentos_rh.sql`. Permissões (`RH`): `MENU_FARDAMENTOS` 1100, `SOLICITAR_FARDAMENTOS` 1101, `CONSULTAR_FARDAMENTOS` 1102, `ENVIAR_FARDAMENTOS` 1103, `COMPRA_FARDAMENTOS` 1104 (Sugestão de Compra **e** Marcar Comprados), `CONFIGURAR_FARDAMENTOS` 1105; o menu abre com qualquer uma. **Concedidas na EMP010** (na própria migration, re-executável): os chefes de pista `medicoesNN` ganharam `RH/MENU` + Menu + Solicitar + Consultar (presos à sua filial em `usuarios_filiais` — o medicoes25 enxerga 25 e 27, como em Medições); a Heloísa e a Suênia (`migrations/conceder_fardamentos_suenia.sql`), as cinco.

- **Pedido** (`fardamentos_pedidos`): posto + data + quem pediu. **Linha** (`fardamentos_pedidos_itens`): funcionário (nome sempre gravado; `id_funcionario` preenchido quando o nome casa com o cadastro ativo do posto), gênero M/F, quantidade e tamanho de camisas, calças e botas, e as duas etapas do RH: **comprado** (`comprado`, `comprado_em`, `comprado_por`) e **enviado** ao posto (`enviado`, `enviado_em`, `enviado_por`) — `migrations/adicionar_compra_fardamentos.sql`. Cada linha anda **a comprar → comprado → enviado**; só se envia o que foi comprado (CHECK `NOT enviado OR comprado` no banco e filtro no UPDATE). Total nunca é coluna.
- **Data do pedido**: sugerida hoje (fuso `America/Recife`, `_hoje_br`), nunca futura, no máximo `DIAS_RETROATIVOS_PEDIDO` = 7 dias para trás — recusado no servidor. Editar sem mudar a data não esbarra na janela.
- **Unidades administrativas** (06/12/2026, `unidades_administrativas`, `migrations/criar_unidades_administrativas.sql`): "filiais fictícias" **Administrativo** e **Motoristas** (EMP010 e EMP012), fora de `filiais` de propósito — nenhum controle de posto as enxerga. Por enquanto só Fardamentos as usa: o pedido é de um posto **ou** de uma unidade (`fardamentos_pedidos.id_unidade_administrativa`, `cod_filial` virou nulo, `ck_fardamentos_pedidos_ponta` exige exatamente um). No código a ponta é a chave `F<cod_filial>` / `U<id>` (`SQL_CHAVE_PONTA`, parâmetro `filial` da URL; número puro de link antigo vale como posto), e as unidades vêm **primeiro** no seletor, num grupo próprio. Só vê cada unidade quem está **autorizado nela** (`fardamentos_unidades_autorizados`, usuário × unidade, `migrations/autorizar_unidades_fardamentos.sql`) — **inclusive o superusuário**, por decisão do cliente; autorizado de início só o Astênio (2), nas duas unidades da EMP010 e da EMP012. É um acesso **a mais**: os postos continuam vindo de `usuarios_filiais` (medicoes01 → filial 1 etc.). A lista é mantida em **Fardamentos → Configurações → Acessos às Unidades** (`/rh/fardamentos/configuracoes/acessos`, `RH/CONFIGURAR_FARDAMENTOS` 1105, não concedida; Configurações virou menu em 08/12/2026): grade usuários × unidades, o Salvar reescreve a lista da empresa — por isso a grade inclui os superusuários mesmo sem vínculo em `usuarios_empresas` (sem eles, salvar apagava a autorização deles). Nomes gravados com só a inicial maiúscula (Administrativo, Motoristas). Unidade não tem cadastro de funcionários: o nome é só digitado. Cadastrar/desativar unidade é pelo banco, sem tela.
- **Tamanhos são listas fixas** (`TAMANHOS_CAMISA`, `TAMANHOS_CALCA`, `TAMANHOS_BOTA`), não texto livre. Calça é só PP a XGG — a numeração 34 a 56 saiu em 06/12/2026 (não existe, disse o cliente); as 4 linhas do pedido 9 (Serra Grande, 04/12/2026) gravadas com 42/46/48 ficaram como estavam: a Sugestão de Compra soma por tamanho, e "G"/"g "/"G." virariam linhas diferentes. A ordem da lista é a ordem das linhas na compra. Quantidade > 0 exige tamanho; linha sem nenhuma peça, sem gênero ou com funcionário repetido no pedido é recusada.
- **Solicitar** (`/rh/fardamentos/solicitar`): ano com setas ← → + posto (só os do usuário); um cartão por pedido com as linhas e o selo de envio. "+ Novo Pedido" abre o formulário (`/rh/fardamentos/pedido/novo`); o nome do funcionário é **digitado, sem sugestão** (pedido do cliente, 01/12/2026: a sugestão do cadastro e o botão "Trazer funcionários do posto" saíram — o cadastro não bate com quem trabalha no posto). O servidor ainda liga `id_funcionario` quando o nome digitado casa com o cadastro. Recusa volta com tudo o que foi digitado. **Não há botão Excluir** (saiu em 08/12/2026): editar o pedido, tirar todos os funcionários e gravar **exclui o pedido** (a tela pergunta antes; o servidor só exclui na edição — pedido novo vazio é recusado). **Pedido com alguma linha comprada não se edita nem se exclui** (o RH comprou pelo que estava pedido; trava no servidor, com `FOR UPDATE`).
- **Consultar** (`/rh/fardamentos/consultar`): período (padrão: 1º de janeiro até hoje) + posto + situação (a comprar / comprados, a enviar / enviados / todos), uma linha por funcionário, totais no rodapé.
- **Marcar Comprados** (`/rh/fardamentos/compras`, `COMPRA_FARDAMENTOS`) e **Marcar Enviados** (`/rh/fardamentos/envios`, `ENVIAR_FARDAMENTOS`): **a mesma tela** (`fardamentos/etapa.html`, `_tela_etapa`), dirigida por `ETAPAS` — coluna, rótulos, filtro padrão e o SQL de quem pode ser marcado/desfeito. Padrão: "a comprar" na compra, "comprados, a enviar" no envio. Marca várias linhas de uma vez com data, hora e quem (sugere o nome do usuário; gravado como digitado, hora local). Linha fora da etapa é ignorada e a mensagem diz quantas. **Desfazer**: envio volta a comprado; compra volta a "a comprar" só se a linha não foi enviada.
- **Sugestão de Compra** (`/rh/fardamentos/compra`, `COMPRA_FARDAMENTOS`): mesmos filtros (padrão: **a comprar** — o que já foi comprado e espera envio não entra; a primeira versão contava "não enviados" e pedia de novo o que estava parado no RH). Um quadro por peça (tamanho × masculino/feminino/total) e um por posto (funcionários + cada peça M/F + total de peças). Nada gravado.
- **Detalhe da farda** (08/12/2026, `fardamentos_detalhes`, `migrations/criar_fardamentos_detalhes.sql`): coluna `fardamentos_pedidos_itens.id_detalhe`, nulo = sem detalhe. Hoje o único é **Faixa refletiva** (EMP010 e EMP012); cadastrar outro é pelo banco, sem tela. No pedido é a coluna **Det.** entre Tipo e Gênero: um "D" quase transparente (sem detalhe) ou aceso em laranja (com); clicar abre o menuzinho para escolher. Detalhe que não é da empresa é recusado no servidor. Em Solicitar e Consultar é a mesma coluna Det. (só exibe o D, aceso ou apagado); em Marcar Comprados/Enviados aparece o selo "D · Faixa refletiva" ao lado do tipo, e a Sugestão de Compra separa o mesmo tipo com e sem detalhe (é outra peça).
- **Bloqueio de pedidos** (08/12/2026, `fardamentos_parametros`, `migrations/criar_fardamentos_parametros.sql`, uma linha por empresa; sem linha = aberto): checkbox "Bloquear pedidos de fardamento" no topo de **Configurações** (`POST /rh/fardamentos/configuracoes/bloqueio`, `CONFIGURAR_FARDAMENTOS`), grava quem e quando. Bloqueado, ninguém inclui, altera nem exclui pedido — trava no servidor (`_bloqueio` no início de `fardamentos_pedido` e em `fardamentos_pedido_excluir`), e Solicitar mostra o aviso e esconde Novo/Editar/Excluir. Marcar Comprados/Enviados continua funcionando. A Suênia (53) ganhou `CONFIGURAR_FARDAMENTOS` em 08/12/2026 (`conceder_fardamentos_suenia.sql`).
- **Tipo de fardamento** (08/12/2026, `fardamentos_tipos`, `migrations/criar_tipos_fardamento.sql`): cada linha do pedido diz o tipo da farda (`fardamentos_pedidos_itens.id_tipo_fardamento`). O tipo diz onde vale: `id_unidade_administrativa` nulo = postos (Aux. Administrativo — era Gerente até 08/12/2026 —, Frentista, Auxiliar de Limpeza); preenchido = só aquela unidade (Administrativo → unidade Administrativo, Motorista → Motoristas). Regra em `_tipos_da_ponta`, conferida no servidor (`_linhas_do_form` recusa tipo de fora); quando a ponta só aceita um tipo, ele é preenchido sozinho. Carga EMP010 e EMP012. Cadastro em **Configurações → Tipos de Fardamento** (`/rh/fardamentos/configuracoes/tipos`, mesma permissão 1105): nome, "vale para", ordem, ativo — tipo não se exclui, inativa. As 114 linhas de antes (EMP010, 21 postos) ficaram **sem tipo** (nulo), mostradas como "Sem tipo" em vermelho; editar o pedido obriga a escolher. Coluna Tipo em Solicitar, Consultar e Marcar Comprados/Enviados, filtro de tipo nessas telas, e a Sugestão de Compra soma os tamanhos **por tipo** (a farda do auxiliar administrativo não é a do frentista).

---

# PDV Matrix

ERP de loja (vendas, estoque, financeiro), módulo próprio no menu principal (`routes/pdv_routes.py`, prefixo `/pdv`, sistema de permissões `PDV`). Especificação: `ESTRUTURA DO FINANCEIRO PARA SISTEMAS DE GESTÃO INFORMATIZADOS.pdf` (Inovai, 16/08/2026).

`_cod_filial()` devolve 1 fixo (loja única por enquanto); quando houver mais de uma, isso passa a sair da tela. A migration cria `cod_filial 1 (Loja)` para a INOVAI (`EMP001`), que não tinha filial nenhuma.

## Trava por empresa (proteção)

`pdv_parametros` (`migrations/criar_pdv_parametros.sql`), uma linha por empresa, coluna `opera_pdv`. **Empresa sem linha não opera com PDV** — é o padrão. Ligada em **Configurações → Configuração de PDV** (`config_pdv` em `configuracoes_routes.py`, `templates/config_pdv.html`, permissão `CONFIGURACOES/CONFIGURACAO_PDV` 1720).

A trava **vale inclusive para o superusuário** — é o único lugar do sistema em que o bypass de superusuário não se aplica, de propósito: é o que impede o módulo novo de aparecer em empresa que não deveria tê-lo. E ela está em **`pode()` / `_checar_acesso()` / `_erro_permissao()`** do `pdv_routes.py`, não só no menu: sem isso a URL digitada à mão entraria. Desmarcar só esconde, não apaga venda nenhuma.

`empresa_opera_pdv()` fica em `services/pdv_service.py`, cacheada em `g` — o menu principal e cada tela do PDV perguntam na mesma requisição.

No menu principal o PDV é a **primeira** opção, antes de Operações.

**Não compartilha nada com o Financeiro do Matrix.** O PDV tem o seu próprio núcleo financeiro (`pdv_contas_financeiras` + `pdv_lancamentos_financeiros`), justamente para que testar na INOVAI não chegue perto de Lucena/Vilela. Todas as tabelas têm prefixo `pdv_`.

## Regra central: a venda encerra a operação comercial

Concluída, a venda **não volta a ser alterada**. Tudo o que acontece depois (baixa de nota a prazo, crédito de cartão, conciliação de maleta) pertence ao módulo de destino e nunca altera a venda original. Nada de campos `valor_dinheiro`/`valor_pix`/`valor_cartao` na venda: forma de recebimento é registro independente, então forma nova não mexe no schema.

    Venda → Itens da Venda
    Venda → Formas de Recebimento → módulo de destino

**Desague de cada forma** (`_desaguar_recebimento`, tudo na mesma transação da venda):

| Forma | Destino |
|---|---|
| DINHEIRO, PIX | `pdv_lancamentos_financeiros` (entrou dinheiro agora) |
| DEBITO, CREDITO | `pdv_cartoes_recebimentos` + `pdv_cartoes_parcelas` (uma linha por parcela; débito gera uma) |
| NOTA_PRAZO | `pdv_notas_prazo` (pendência do cliente) |
| CONSIGNACAO | `pdv_consignacoes` (maletas, conciliação própria) |

O detalhe das parcelas de cartão existe **mesmo com antecipação de recebíveis** — é ele que responde depois "essa venda foi em quantas vezes". A previsão de crédito sai dos dias da operadora; a diferença de arredondamento vai toda na **última** parcela, para a soma fechar com o valor do cartão.

A venda só é concluída depois de duas validações: soma dos itens = total, e soma dos recebimentos = total. Comparação **em centavos** (`_centavos`), não em float. Nota a prazo e consignação exigem cliente identificado.

## Telas

`/pdv` (menu) → Realizar Venda (`/pdv/vender`), Consultar Vendas (`/pdv/vendas`, com detalhe em `/pdv/vendas/<id>`) e Cadastros (`/pdv/cadastros`).

O detalhe da venda mostra, abaixo do documento original, **o que aquela venda produziu** em cada módulo — a rastreabilidade que o documento exige (da parcela de cartão ou do título de volta até a venda e o vendedor).

**O produto entra pelo SKU.** `pdv_produtos.codigo` virou **`sku`** (`migrations/pdv_produtos_sku.sql`), único por empresa — é o que o **leitor de código de barras** lê, então é a chave de entrada da venda, não um campo ao lado da descrição. Na tela de venda a linha começa pelo SKU (Enter do leitor ou Tab resolvem), e a descrição, o preço e a promoção aparecem sozinhos.

Ao lado do SKU, a **lupa** abre a busca (`GET /api/produtos/buscar`), com dois campos independentes:

| Campo | Como funciona |
|---|---|
| **Produto** | vários termos na mesma linha, todos obrigatórios (E, não OU) — ver `_condicoes_descricao()` |
| **Marca** | vale **sozinha** (lista tudo da marca) ou junto com a descrição |

```
regata            → descrição COMEÇA com "regata"
*bossa            → contém "bossa" em qualquer posição
*regata *uv50     → contém os dois
regata *uv50      → começa com "regata" E contém "uv50"
top speed power   → COMEÇA com a frase inteira
```

> A frase **sem asterisco não é quebrada em termos** de propósito: quem digita várias palavras sem asterisco está escrevendo o começo do nome, e "começa com top E começa com speed" nunca daria resultado.

Um dos dois basta. As marcas oferecidas são só as que **aquela loja** trabalha — a lista da empresa traria marcas que ela não tem. O resultado sempre traz o SKU. Limite de 200 linhas (`LIMITE_BUSCA_PRODUTOS`), avisando quando há mais; só a maior marca d'O Closet (LIVE, ~1.100 peças) passa disso.

> A tela de venda **não embute mais a lista de produtos**: com as ~2.200 peças d'O Closet ela pesava 529 KB por abertura; agora são 43 KB, e produto se consulta sob demanda (`GET /api/produtos/sku/<sku>` e a busca acima).

**Vendedora é da loja, não da empresa.** `pdv_vendedores` tem `cod_filial` (`migrations/vendedores_por_filial.sql`): quem vende numa filial não aparece na outra — no cadastro, no seletor da tela de venda, nem na conclusão da venda, que recusa vendedor de outra loja (é pelo vendedor que se responde "quem vendeu isto"). Na especificação isso é a chave **`"por_filial": True`**, que faz a listagem filtrar, o registro novo nascer na filial corrente e o update/delete não saírem dela. Os demais cadastros continuam por empresa.

**Os cadastros são dirigidos por especificação**: `CADASTROS` em `pdv_routes.py` descreve tabela, PK, campos e tipos, e `templates/pdv/cadastro.html` monta a grade a partir disso. Cadastro novo = uma entrada no dicionário, sem template nem endpoint novo. Excluir registro já usado numa venda cai em erro de FK e a mensagem manda desativar em vez de excluir — histórico não se apaga.

**Dinheiro não escolhe conta.** O lançamento financeiro exige uma conta (é o extrato), mas na venda a vendedora não escolhe onde o dinheiro cai — cai na gaveta. A conta que é a gaveta leva `caixa_padrao` no cadastro (**uma por empresa**, garantido por índice único parcial `uq_pdv_caixa_padrao`) e o backend a resolve sozinho. PIX, sim, pede a conta. Sem gaveta marcada, a venda em dinheiro é recusada com a mensagem de como resolver.

## O produto na loja: catálogo único, lista e saldo por filial

    pdv_produtos          → cadastro central da EMPRESA (SKU, descrição, preço, marca…)
    pdv_produtos_filiais  → quais peças a LOJA trabalha e quanto ela tem

`migrations/criar_pdv_produtos_filiais.sql`, serviço em `services/pdv_produtos_filiais_service.py`.

A peça é a mesma em qualquer loja — mesmo SKU, mesma descrição, mesmo preço —, mas cada loja tem a **sua** lista: sem isso uma filial pequena carregaria itens que nunca vendeu e que já saíram de linha. **`pdv_produtos` não tem saldo nenhum**: `quantidade_atual`, `quantidade_reservada`, `estoque_minimo` e `estoque_maximo` saíram de lá e vivem na filial (manter cópia nos dois lugares divergiria na primeira falha e ninguém saberia qual vale).

**Como o item entra na loja:**

| | |
|---|---|
| Sozinho | qualquer movimento ali (venda, entrada, importação, ajuste, transferência) — `movimentar()` chama `garantir_produto_na_filial()`. Receber a mercadoria já inclui o item |
| Pelo SKU | digitado em Estoque → "Incluir produto nesta loja", para preparar a loja para uma peça que ainda vai chegar (`incluir_por_sku`) |

**Como o item sai: nunca é apagado.** Venda e movimento apontam para ele. Ele fica **`OCULTO`** — some das telas e da busca da venda, mas continua contando em qualquer relatório de vendas passadas. Ocultar exige saldo zero. E se a peça voltar a se movimentar ali, ela **reaparece sozinha** (o movimento é a prova de que a loja trabalha aquilo de novo).

**Nada some automaticamente.** `MESES_SEM_MOVIMENTO` = 6: a tela `/pdv/estoque/obsoletos` **sugere** os zerados e parados há mais tempo que isso, e quem decide é quem cuida da loja — zerar quer dizer repor, não sair de linha.

**Calculados, nunca gravados**: Disponível (`quantidade_atual − quantidade_reservada`) e "abaixo do mínimo".

A **campanha é da empresa**, não da loja: `produtos_do_filtro()` varre o cadastro central, porque o preço promocional vale em qualquer filial que trabalhe a peça. A **entrada de mercadorias** também enxerga o catálogo inteiro — é por ela que uma peça nova passa a existir na loja.

Permissão `PRODUTOS_FILIAL` 1910.

## Estoque (fase 2)

`pdv_estoque_movimentos` é o **extrato do produto**: entrada positiva, saída negativa, cada linha com `tipo_origem`/`id_origem` dizendo de onde veio. `pdv_produtos.quantidade_atual` é o consolidado dele.

> **Ninguém escreve o saldo por fora** de `services/pdv_estoque_service.py`. Quem movimenta chama `movimentar()`, que grava o movimento, ajusta `pdv_produtos_filiais.quantidade_atual` **da loja** e inclui o item nela se ainda não estava — tudo na mesma transação, com o cursor de quem chamou. Saldo sem movimento é saldo sem lastro; para acertar, use Estoque → Ajustar.

Telas: `/pdv/estoque` (posição de todos os produtos + ajuste manual) e `/pdv/estoque/<id>` (extrato do produto no período: saldo inicial + entradas − saídas = saldo final, com o saldo corrente calculado linha a linha, nunca persistido). Tipos de ajuste: `ENTRADA` e `DEVOLUCAO` sempre somam, `PERDA` sempre subtrai, `AJUSTE` respeita o sinal digitado (é o que acerta inventário nos dois sentidos). Entrada com custo informado atualiza `custo_atual`/`ultimo_preco_compra` (o parâmetro do sistema é Último Preço de Compra).

A venda baixa o estoque na **mesma transação** (`baixar_itens_da_venda`) — Itens da Venda → Movimentações de Estoque.

## Entrada de Mercadorias (fase 3)

    CT-e → Nota Fiscal de Entrada → Itens → custo (mercadoria + frete) → Estoque + Contas a Pagar

Tabelas: `pdv_fornecedores`, `pdv_ctes`, `pdv_notas_entrada`, `pdv_notas_entrada_itens`, `pdv_titulos_pagar` (`migrations/criar_pdv_entrada_mercadorias.sql`). Fornecedores e CT-e são cadastros comuns — entraram como duas entradas no `CADASTROS`, sem template nem endpoint novo.

**O CT-e é lançado antes da nota**, de propósito: durante a entrada ele é vinculado à compra e o **frete vira custo da mercadoria**. `ratear_frete` (`services/pdv_entrada_service.py`) distribui proporcionalmente ao valor de cada item, **em centavos**, jogando a sobra no último item — a soma dos rateios fecha exata com o frete. `custo_unitario` = (valor do item + frete rateado) ÷ quantidade; é ele que vai para o estoque e vira `custo_atual`/`ultimo_preco_compra` (parâmetro do sistema: Último Preço de Compra).

Concluir a nota, numa transação só: grava cabeçalho e itens → rateia o frete → dá entrada no estoque (`tipo_origem = 'NOTA_ENTRADA'`) → atualiza o custo do produto → gera os títulos a pagar. Se houver parcelas, a soma delas tem que fechar com o total da nota (comparação em centavos). `parcelar()` sugere a divisão (sobra na última) e a tela deixa editar valor e vencimento de cada uma.

> **Comprar não é pagar.** A entrada **não gera lançamento no fluxo de caixa** — gera obrigação em `pdv_titulos_pagar`. A saída de dinheiro só nasce na baixa do título. O teste confere isso explicitamente.

Telas: `/pdv/entradas` (lista), `/pdv/entradas/nova`, `/pdv/entradas/<id>` (documento + o que ele produziu no estoque e no CP) e `/pdv/contas-pagar` (títulos, com vencidos em destaque).

## Financeiro / Fluxo de Caixa (fase 4)

`services/pdv_financeiro_service.py`. Menu próprio em `/pdv/financeiro`.

> **Fluxo de Caixa é dinheiro.** Título a receber não é dinheiro; título a pagar não é saída. O lançamento nasce no momento em que o valor efetivamente se movimenta. Isto é o que decide onde cada operação lança:
>
> | Operação | Lança? |
> |---|---|
> | Venda em dinheiro/PIX | **sim** (+) |
> | Nota a Prazo → Títulos a Receber | **não** — só reorganiza a obrigação |
> | Baixa de nota ou de título a receber | **sim** (+) |
> | Entrada de mercadoria (a compra) | **não** — gera obrigação |
> | Pagamento de título a pagar | **sim** (−) |

Toda gravação passa por `lancar()`, que recebe o cursor de quem chamou e roda na transação do fato que a originou. **Saldo não é coluna em lugar nenhum** — `saldo_ate()` reconstrói a partir do `saldo_inicial` do cadastro mais os lançamentos anteriores.

**Transferência entre contas** não tem tabela própria: são dois lançamentos (−X e +X) amarrados pelo mesmo `id_transferencia`, que é o id do primeiro. O Caixa Geral soma as transferências **à parte** e as mostra numa nota de rodapé — os saldos individuais mudaram mesmo, mas para a empresa não houve receita nem despesa. Sem isso o total de entradas seria lido como faturamento.

**Conciliação bancária** é a coluna `conciliado` no lançamento, marcada em lote na tela de extrato. É conferência contra o extrato do banco — **não altera valor nenhum**.

**Caixa do dia** (`/financeiro/caixa`, permissão `CAIXA` 1920): um dia, todas as contas ou uma, em grid. Positivo entra, negativo sai; cada conta mostra **saldo inicial → saldo final** (o inicial vem de `saldo_ate()`, que hoje dá o acumulado já que os cadastros nascem com saldo inicial zero) e o rodapé consolida a empresa.

> **Não tem tabela própria** (`migrations/criar_pdv_caixa_diario.sql` só cria a permissão). É uma forma de olhar e lançar sobre `pdv_lancamentos_financeiros`. Uma `lancamentos_caixa` separada partiria a verdade do caixa em duas: venda em dinheiro, baixa de nota e pagamento de título já gravam ali, e o caixa do dia nunca fecharia com o Caixa Geral nem com o extrato.

O grid mostra **tudo** o que passou na conta no dia, mas só o lançamento **`MANUAL`** é editável (`ORIGENS_EDITAVEIS`): o que veio de venda, baixa ou transferência é consequência daquele documento — alterar aqui faria o caixa deixar de bater com ele. O endpoint recusa, não só a tela.

### Títulos a Pagar: menu, consulta e fluxo de caixa

`Financeiro → Títulos a Pagar` abre um **menu** (`/pdv/financeiro/titulos-pagar`, `templates/pdv/menu_titulos_pagar.html`) com **Consulta de Títulos**, **Fluxo de Caixa** e a entrada de títulos manuais.

- **Consulta de Títulos** (`/pdv/contas-pagar`) filtra por **mês + ano do vencimento + situação** (mês "Todos" é o padrão: quem abre quer ver o que deve). Três valores no topo — em aberto, já pago e total do filtro — e rodapé somando as colunas Valor e Baixado. Tudo calculado na consulta, nada persistido.
- **Consulta por Grupo e Conta** (`/financeiro/titulos-pagar/por-grupo`, `totais_por_grupo_conta()`): a mesma base vista de cima — **só os totais**, uma linha por conta gerencial, subtotal por grupo e total geral, com os mesmos três filtros. Título sem tipo de despesa (o que vem de nota de entrada) entra como "Sem classificação": deixá-lo de fora faria o total não bater com o da Consulta de Títulos.
- **Fluxo de Caixa** (`/financeiro/titulos-pagar/fluxo-caixa`, `FLUXO_CAIXA_PAGAR` 1960, `fluxo_caixa_pagar()`): uma linha por **compromisso**, uma coluna por mês. As parcelas de um mesmo pagamento ("FOLHA (2/12)", "(3/12)"…) são agrupadas por fornecedor + descrição sem o sufixo de parcela (`_identidade`, `_RE_PARCELA`) — os 182 títulos d'O Closet viram 63 compromissos em 9 blocos de conta gerencial. Recalculado a cada abertura, nada gravado.

**Fornecedor e descrição são campos separados** (`migrations/pdv_titulos_descricao_fornecedor.sql`): `pdv_titulos_pagar.descricao` é sempre o que se está pagando; o fornecedor só é preenchido quando existe fornecedor mesmo. Na carga, "Contato" trazia de tudo — LIVE e RECCO, mas também nome de funcionária, de sócio e rótulo genérico ("CARTÃO", "EMPRESA", "SIMPLES NACIONAL"); só a lista `FORNECEDORES` do script vira cadastro (21 dos 43 contatos, 71 dos 182 títulos) e nos demais o contato entra na descrição, para não se perder.

Telas: `/pdv/financeiro` (menu), `/financeiro/caixa-geral` (consolidado, uma linha por conta + total), `/financeiro/extrato[/<id_conta>]` (extrato + conciliação), `/financeiro/lancamentos` (lançamento manual e transferência), `/financeiro/notas-prazo` (receber e converter em títulos), `/financeiro/titulos-receber` e `/pdv/contas-pagar` (com o pagamento).

Baixa parcial é aceita nos três lados: `valor_baixado` acumula e a situação só vira BAIXADO/BAIXADA quando quita. Baixar acima do saldo em aberto é recusado.

## Títulos Manuais e Orçamento de Despesas

A despesa que não passa por nota de entrada: luz, água, telefone, aluguel. Duas telas em `Financeiro`, serviço em `services/pdv_titulos_manuais_service.py`, migration `migrations/criar_pdv_titulos_manuais.sql`.

> **O título manual não tem tabela própria — é uma `origem` em `pdv_titulos_pagar`.** Ele gera a *mesma* obrigação que a compra gera. Uma `pdv_titulos_manuais` separada partiria Contas a Pagar em duas: total em aberto, vencidos e fluxo projetado passariam a somar duas fontes, e a primeira tela que esquecesse uma delas mentiria (mesmo raciocínio de `criar_pdv_caixa_diario.sql`). Origens: `NOTA_ENTRADA` (default, e é o que os títulos antigos receberam), `MANUAL`, `ORCAMENTO`.
>
> **O orçamento, esse sim, é tabela separada.** Previsão não é obrigação: o valor previsto da luz de outubro não deve nada a ninguém, não vence, não é baixado e **não pode aparecer em Contas a Pagar**. `pdv_orcamento_despesas` (uma linha por tipo/ano/mês) só vira título quando alguém confirma o mês.

- `pdv_despesas_tipos` — catálogo por empresa (nome, grupo, `dia_vencimento`), entrada nova no `CADASTROS` (`/pdv/cadastros/despesas-tipos`), sem template nem endpoint novo.
- Colunas novas em `pdv_titulos_pagar`: `origem`, `id_pdv_despesa_tipo`, `id_pdv_orcamento`, `competencia`, `observacao`.
- **`competencia` é o mês a que a despesa se refere, não o do vencimento** — a luz de agosto vence em setembro e continua sendo despesa de agosto. É por ela que as duas telas filtram o mês.
- **Títulos Manuais** (`/pdv/financeiro/titulos-manuais`, `TITULOS_MANUAIS` 1930): filtro competência/situação, inclusão em linha nova no próprio bloco (padrão de `saldos_contas_bancarias.html`), com parcelamento via `parcelar()`. Excluir só vale para `MANUAL`/`ORCAMENTO` **e** sem nada baixado — título com baixa já virou saída de caixa e o lançamento ficaria órfão; título de nota de entrada pertence àquele documento (recusado no serviço, não só na tela).
- **Orçamento** (`/pdv/financeiro/orcamento`, `ORCAMENTO_DESPESAS` 1940): grade tipo × 12 meses, previsto digitado célula a célula; **duplo clique replica o valor até dezembro** (`replicar_previsao` — "de agosto em diante" é o caso comum). Previsto zerado apaga a linha, salvo se ela já gerou título. "Gerar títulos do mês" (`gerar_titulos_do_mes`) cria um título por previsão que ainda não gerou nenhum — **rodar de novo não duplica** (`NOT EXISTS` sobre `id_pdv_orcamento`). Previsto × lançado × pago é recalculado a cada abertura, nunca gravado.
- Permissão do cadastro: `DESPESAS_TIPOS` 1950.

### Classificação gerencial (grupos e contas do Fluxo de Caixa)

`pdv_despesas_tipos.cod_grupo` / `cod_conta` apontam para `grupos_gerenciais` + `contas_gerenciais` do Matrix (`migrations/classificar_despesas_pdv.sql`). **A classificação fica no tipo, não no título** — repeti-la na linha do título seria a mesma verdade em dois lugares, que diverge na primeira correção; reclassificar o tipo conserta de uma vez todos os títulos dele, inclusive os já pagos. Sem FK composta de propósito: `contas_gerenciais` tem triggers que bloqueiam INSERT/DELETE.

### Carga do Contas a Pagar d'O Closet (13/08/2026)

`carga_contas_pagar_ocloset.py` (roda com `--aplicar`; sem a flag simula). Origem `IMPORTADO` (também listada e excluível em Títulos Manuais), com `chave_origem` (vencimento + contato + descrição + valor) e índice único parcial — **rodar de novo não duplica**.

- **A classificação sai do CONTATO, não da coluna "Categoria" do arquivo.** No arquivo a mesma despesa recorrente troca de categoria conforme o mês: o cartão do Sam's Club é "Despesas administrativas" em setembro, "Compra de insumos" em outubro e "Marketing" em dezembro; a SECRAN aparece com três nomes. Quem recebe é estável — a categoria do arquivo só desempata contato desconhecido (na carga real não foi preciso: 173 linhas pelo contato, 9 pela descrição, 0 pela categoria).
- **Uma linha do arquivo = um título de parcela única**: o arquivo já vem parcela a parcela, com o vencimento de cada uma.
- Primeira carga (13/08/2026): **182 títulos, R$ 463.966,84** — 09/2026 (67, R$ 183.756,86), 10/2026 (62, R$ 155.958,69), 12/2026 (53, R$ 124.251,29). Dois dos quatro CSVs eram **o mesmo mês baixado duas vezes** (a carga compara o conteúdo e ignora), e **novembro não veio** naquela exportação.
- **Novembro/2026 importado depois** (`contas-a-pagar-2026-08-21.csv`): **56 títulos, R$ 126.077,09**, todos classificados. O total da EMP013 passou a **238 títulos, R$ 590.043,93**. Como a `chave_origem` já existia, foi só rodar o mesmo script apontando para uma pasta com o arquivo novo — os 182 anteriores não foram tocados.

**Permissões** (sistema `PDV`): `MENU` 1600, `VENDER` 1610, `CONSULTAR_VENDAS` 1620, `CADASTROS` 1630, `CLIENTES` 1640, `PRODUTOS` 1650, `VENDEDORES` 1660, `CONTAS_FINANCEIRAS` 1670, `OPERADORAS_CARTAO` 1680, `LANCAMENTOS` 1690, `NOTAS_PRAZO` 1700, `CAIXA_CENTRAL` 1710, `ESTOQUE` 1720, `AJUSTE_ESTOQUE` 1730, `FORNECEDORES` 1740, `CTE` 1750, `ENTRADA_MERCADORIAS` 1760, `CONTAS_PAGAR` 1770, `FINANCEIRO_MENU` 1775, `EXTRATO` 1780, `CAIXA_GERAL` 1790, `TRANSFERENCIAS` 1800, `CONCILIACAO` 1810, `TITULOS_RECEBER` 1820, `BAIXAR_PAGAR` 1830. Nenhuma concedida a ninguém — só bypass de superusuário.

Migrations: `criar_pdv_matrix.sql` (14 tabelas), `criar_pdv_parametros.sql`, `criar_pdv_estoque.sql`, `criar_pdv_entrada_mercadorias.sql`, `criar_pdv_financeiro.sql`. Todas as tabelas com RLS habilitado.

## Caixa Central de Vendas (fase 5)

`/pdv/caixa-central` — conferência do dia pelo Financeiro, com os totais por forma de recebimento (é o que se confere contra o caixa e as maquinetas) e a lista de vendas com seus recebimentos.

> **Corrigir um atributo do recebimento não é reabrir a venda.** Só dois campos são corrigíveis, e a lista está explícita em `CAMPOS_CORRIGIVEIS`: `id_pdv_operadora` e `qtd_parcelas`. Valor, produto, cliente, vendedor e o total da venda **não entram nela de propósito** — o endpoint ignora qualquer outro campo que venha no JSON.

Ao corrigir, as parcelas de cartão são **refeitas** (elas são derivadas da operadora e da quantidade), mas o valor total do recebimento continua o mesmo — o que muda é como ele se distribui no tempo. Cada alteração grava uma linha em `pdv_caixa_central_auditoria` (`migrations/criar_pdv_caixa_central.sql`) com valor anterior, valor novo, descrição por extenso dos dois, usuário e data/hora. As correções do dia aparecem na própria tela.

**Gerencial de cartões** (`/pdv/caixa-central/cartoes`): distribuição por quantidade de parcelas (operações, valor, % e ticket médio), quebra por operadora e **prazo médio de recebimento ponderado pelo valor** — o prazo que a empresa teria caso não antecipasse, que comparado ao custo da antecipação diz se antecipar compensa. É para isto que o detalhe das parcelas é preservado mesmo com antecipação.

### Bug corrigido (não reintroduzir)

- **`qtd_parcelas` zerada virava 1 silenciosamente**: o parse era `int(_num(x, 1)) or 1`, então um `0` digitado por engano caía no fallback e transformava uma venda em 6x numa venda à vista — passando pela validação `valor < 1`, que nunca via o zero. Agora o parse não tem fallback (`_num(x, 0)`) e o zero é recusado.

## Canais de Venda

Uma loja vende por mais de uma porta: balcão, e-commerce, outlet. **Canal não é filial** — tratar canal como filial obrigaria a dividir o estoque, e na maioria dos casos ele é o mesmo (a peça está na loja e também é anunciada no site). `pdv_canais_venda` (`migrations/criar_pdv_canais_venda.sql`), por `(cod_empresa, cod_filial)`, com um canal `padrao` por filial (índice único parcial).

**O parâmetro `pdv_parametros.estoque_por_canal` decide o modelo:**

| | Saldo | Transferência entre canais |
|---|---|---|
| `FALSE` (padrão) | um só, da filial | não existe — a tela recusa |
| `TRUE` | por canal, somado dos movimentos | obrigatória para mover peça |

**O canal é gravado no movimento e na venda nos dois modos** (`pdv_estoque_movimentos.id_pdv_canal`, `pdv_vendas.id_pdv_canal`) — mesmo com estoque compartilhado dá para saber quanto o e-commerce vendeu. Com `estoque_por_canal = TRUE`, o ajuste de estoque **exige** o canal (senão o saldo cairia num limbo "sem canal", que a tela de transferência mostra à parte).

`transferir_estoque()` (`services/pdv_canais_service.py`) é um **par de movimentos** — saída num canal, entrada no outro — que se anulam em `quantidade_atual`: a peça continua na loja, só mudou de vitrine.

Telas: `/pdv/canais` (canais por filial + o parâmetro) e `/pdv/canais/transferir`. Permissões `CANAIS_VENDA` 1850 e `TRANSFERIR_ESTOQUE` 1860.

**N'O Closet (EMP013)**: uma filial (1) e três canais — Loja Física (padrão), E-commerce, Outlet — com **estoque compartilhado**, que é o que o arquivo de estoque da loja reflete.

## Importação do estoque (implantação)

`services/pdv_importacao_estoque_service.py` + `/pdv/estoque/importar` (permissão `IMPORTAR_ESTOQUE` 1870). É carga de **implantação**: depois disso o estoque anda pelo fluxo normal (venda, entrada, ajuste).

Colunas novas em `pdv_produtos`: `marca`, `categoria`, `cor`, `tamanho`, `quantidade_reservada`, `estoque_minimo`, `estoque_maximo` (`migrations/criar_pdv_importacao_estoque.sql`). **Não** viraram coluna, por serem calculadas: Disponível (`quantidade_atual − quantidade_reservada`), Abaixo do mínimo, Valor em estoque (custo e venda). "Vendido 30d/90d/12m" e "Última venda" saem das vendas.

**O SKU vira `pdv_produtos.codigo`** e não é único no arquivo: a mesma peça aparece uma vez por loja. Vira **um produto** com **um movimento por linha**, cada um no seu canal — "Loja Principal + E-commerce" e "Recebimento (a conferir)" → Loja Física; "Loja Outlet" → Outlet (`MAPA_CANAIS`).

**Reimportar é seguro**: produto sem movimento recebe a carga inicial (ENTRADA por linha); produto com histórico recebe só o **ajuste da diferença** entre o arquivo e o saldo atual.

> **A gravação é em lote, de propósito.** ~2.200 produtos num banco remoto: uma consulta por produto (o caminho de `movimentar()`) não terminava — a primeira versão estourou 2 minutos. A versão em lote roda em ~10 s. O princípio continua: nenhum saldo sem movimento — os movimentos são inseridos e o `quantidade_atual` é somado a partir deles, na mesma transação.
>
> **`execute_values` precisa de `fetch=True`** para o `RETURNING` dos produtos novos: ele grava em páginas de 100 e, sem isso, só a última página devolve id — as demais ficavam sem id e a importação quebrava com `KeyError` no SKU.

**Carga de 13/08/2026 (EMP013)**: 2.184 linhas → 2.178 produtos, 2.184 movimentos, 3.794 peças (3.252 Loja Física + 542 Outlet), 249 reservadas, R$ 406.761,46 em custo. Confere com o arquivo.

> **A importação traz sempre o preço cheio.** Em 677 linhas do arquivo de 13/08/2026 o "Valor em estoque (venda)" é menor que `quantidade × Preço de venda` (descontos de 25% a 55%): a peça estava em promoção no sistema de origem. O `preco_venda` gravado é o **preço cheio** da coluna correspondente — o desconto passa a ser expresso por **campanha** (ver acima), que é onde ele tem período e pode ser pausado. A preço cheio o estoque vale R$ 971.546,96; com aqueles descontos, R$ 855.993,51.

## Campanhas (preço promocional)

    Campanha (nome + período + desconto)
      → Itens da Campanha (carregados por filtro: marca, categoria ou todos)
      → Venda dentro do período usa o preço promocional

`pdv_campanhas` + `pdv_campanhas_itens` (`migrations/criar_pdv_campanhas.sql`), serviço em `services/pdv_campanhas_service.py`. Menu próprio em `/pdv/campanhas`, com **Cadastrar Campanha** (`/campanhas/cadastrar`) e **Itens da Campanha** (`/campanhas/itens`, filtrada por ano).

**O que se grava por item é o percentual de desconto**, não o preço. O promocional é calculado (`preco_venda × (1 − desconto/100)`) — valor derivado não vira coluna. O preço que efetivamente valeu fica em `pdv_vendas_itens.preco_unitario`, e `pdv_vendas_itens.id_pdv_campanha` diz por qual campanha o item saiu.

**A promoção é resolvida no servidor**, em `promocoes_do_dia()`, não pelo que a tela mandou: uma tela aberta desde ontem, com campanha já encerrada, não vende no preço velho. Produto em duas campanhas ao mesmo tempo fica com o **maior desconto** — critério fixo, para não depender da ordem de cadastro.

**Situação da campanha** (substituiu o `ativo` booleano — com três estados, dois flags se contradiriam):

| | Efeito |
|---|---|
| `ATIVA` | vale enquanto o dia estiver dentro do período |
| `PAUSADA` | suspensa; volta a valer ao ser retomada |
| `ENCERRADA` | interrompida antes do previsto — **`data_fim` vira hoje**, para o período gravado refletir o que de fato valeu. Não tem volta: para valer de novo, cria-se outra |

Carregar itens grava **em lote** (o filtro pode alcançar os ~2.200 produtos) com `ON CONFLICT DO UPDATE`: rodar o filtro de novo com outro percentual **corrige em vez de duplicar**. Campanha que já tem venda **não pode ser excluída** (FK de `pdv_vendas_itens`) — a mensagem manda encerrar.

Permissões: `CAMPANHAS_MENU` 1880, `CAMPANHAS` 1890, `CAMPANHAS_ITENS` 1900.

### Carga das promoções de implantação (EMP013)

`carga_promocoes_ocloset.py` (script de linha de comando, roda com `--aplicar`; sem a flag só simula). O arquivo de estoque não tem coluna de preço promocional, mas ele se revela: onde `Valor em estoque (venda)` é menor que `quantidade × Preço de venda`, a peça está com desconto —

    desconto = 1 − (valor_venda ÷ quantidade) ÷ preço_de_venda

Os percentuais são **arredondados ao inteiro**: o arquivo produz 30,01 / 30,02 / 54,99 por arredondamento de centavos, e os valores reais são 25, 30, 35, 40, 50 e 55%.

Tudo entra numa **campanha só** — é o que o modelo permite, já que o percentual é gravado por item. Carga de 13/08/2026: **673 SKUs** (32 a 25%, 270 a 30%, 39 a 35%, 191 a 40%, 114 a 50%, 27 a 55%), campanha "Promoções vigentes em 13/08/2026", de 13/08 a 31/12/2026 (o término é palpite — ajustável na tela).

Confere com o arquivo: estoque a preço promocional dá R$ 855.993,46 contra R$ 855.993,51 do arquivo — **5 centavos** de diferença em R$ 856 mil, resíduo do arredondamento dos percentuais.

## Devolução e Cancelamento (fase 6)

Não está no documento da Inovai, mas segue o princípio dele: **devolver é operação nova**, com documento próprio (`pdv_devolucoes` + `pdv_devolucoes_itens`, `migrations/criar_pdv_devolucoes.sql`), que aponta para a venda de origem. `services/pdv_devolucao_service.py`.

A venda original **não é alterada** — itens, valores e formas de recebimento continuam como estavam. O único campo que muda é `situacao`, e só na devolução total: é marcador de estado, não alteração de valores. **Cancelamento é a devolução total**, mesma tabela e mesmo caminho; não existe apagar venda.

`itens_disponiveis()` calcula `vendido − já devolvido` por item da venda — é isso que impede devolver duas vezes a mesma peça (validado no serviço, não só na tela). O preço usado é o **efetivo** (`valor_total ÷ quantidade`), já com o desconto que o item levou na venda.

**Destino do valor** — e só o primeiro mexe em caixa, pelo princípio de sempre:

| Destino | Efeito |
|---|---|
| `DINHEIRO` | lançamento **negativo** na conta escolhida |
| `ABATIMENTO_NOTA_PRAZO` | reduz a nota a prazo em aberto — **sem lançamento**, dinheiro nenhum trocou de mãos |
| `ESTORNO_CARTAO` | marca as parcelas como `ESTORNADO` — **sem lançamento**, o estorno chega pelo acerto da operadora |

Os itens sempre voltam ao estoque (`tipo = 'DEVOLUCAO'`, pelo custo com que saíram). A tela só oferece abatimento se existe nota a prazo em aberto, e estorno se houve cartão.

Telas: `/pdv/devolucoes` (lista), `/pdv/devolucoes/nova/<id_venda>` (a partir do botão no detalhe da venda) e `/pdv/devolucoes/<id>`. Permissão `PDV/DEVOLUCOES` 1840.

## Pendente no PDV

- **Integração TEF** (o documento a cita como "quando aplicável"): hoje a operadora e o NSU são digitados.
- **Boletos**: `pdv_titulos_receber` já suporta o conceito (título com valor e vencimento); falta emissão/identificação.
- **Múltiplas filiais**: `_cod_filial()` devolve 1 fixo.

---

# Canivete Suíço

Módulo pessoal (`routes/canivete_routes.py`, prefixo `/canivete`): Finanças Pessoais e Agenda. Permissões no sistema `CANIVETE`: `MENU`, `AGENDA`, `FINANCAS_PESSOAIS_MENU`, `FINANCAS_PESSOAIS_LANCAR`, `FINANCAS_PESSOAIS_CONSULTAR`, `FINANCAS_PESSOAIS_CONFIGURACOES`.

- **Finanças Pessoais** são **por usuário** (`fp_lancamentos`, `fp_classificacoes`, `fp_contas_bancarias` — chaveadas por `id_usuario`, não por empresa).
- **Competência ≠ data** em `fp_lancamentos` (`migrations/adicionar_competencia_fp_lancamentos.sql`, 11/09/2026): `data` é quando o dinheiro saiu, `competencia` (dia 1 do mês) é o mês a que o lançamento pertence — boleto de agosto pago em setembro tem data em setembro e aparece em **agosto**. Lançar e Consultar filtram **só pela competência**. Na inclusão e no botão Pagar a competência é o **mês da tela**; o Pagar grava a data de hoje. Não voltar a filtrar por `EXTRACT(... FROM data)`.
- **Orçamento é mensal** (`fp_orcamentos_mensais`, `migrations/criar_fp_orcamentos_mensais.sql`, 11/11/2026): uma linha por classificação × competência; mês sem linha = orçado zero. Antes era `fp_classificacoes.valor_orcado`, um valor só para todos os meses — mudar reescrevia o passado. Essa coluna **não é mais lida** (ficou como registro); `ajustar_ao_real` continua na classificação. A carga copiou o valor antigo para 07–11/2026, respeitando a data de criação da classificação e, nas inativas, o último mês com lançamento. Tela **Configurações → Orçamento Mensal** (`fp_config_orcamento`): setas de mês, coluna do mês anterior como referência, valor zero apaga a linha do mês, e **"Copiar de <último mês orçado>"** só aparece em mês vazio (nunca sobrescreve; leva só as classificações ativas). Consultar avisa quando o mês não tem orçamento, e o Pagar tira o sinal do orçamento **do mês da tela**.
- **Gerenciador de Problemas** (11/11/2026, `CANIVETE/PROBLEMAS` 1320, não concedida — só superusuário; `migrations/criar_gerenciador_problemas.sql`): **por empresa**, não por usuário — todos com a permissão na empresa veem as mesmas pastas. O processo começa pela **pasta** (`problemas_pastas`: nome único por empresa sem diferenciar maiúsculas, descrição, quem criou e **data de criação**, mostrada no cartão e no topo da pasta) e dentro dela os **problemas** (`problemas`: título, descrição, prioridade ALTA/MEDIA/BAIXA, status ABERTO/EM_ANDAMENTO/RESOLVIDO, responsável em texto livre, solução). `resolvido_em` nasce ao virar RESOLVIDO e é limpo se reabrir; contagens por status e "dias em aberto" são calculados. Pasta com problema não se exclui (sem CASCADE). Telas `/canivete/problemas` (cartões das pastas) e `/canivete/problemas/pasta/<id>` (filtro Pendentes/Abertos/Em andamento/Resolvidos/Todos, ordem resolvido por último → prioridade → antiguidade), templates em `templates/canivete/problemas/`. `criado_em` vem do `NOW()` em UTC: `_utc_para_local` tira 3 h para exibir.
- **Atalhos no topo** (`base.html`): 💰 Finanças Pessoais à esquerda de 📅 Agenda. O de finanças exige `CANIVETE/MENU` **e** `CANIVETE/FINANCAS_PESSOAIS_MENU`; o da agenda exige `CANIVETE/AGENDA`. Superusuário vê ambos.
## Agenda — Programação do Dia

A caixa verde de hoje (`agenda_dia_tarefas`, montada em `agenda()` e renderizada em `templates/canivete/agenda.html`).

**Fuso horário**: o servidor roda em UTC, então `date.today()` virava o dia às 21h daqui e a programação se esvaziava três horas antes. Agora tudo no módulo usa `_hoje_br()` (`ZoneInfo("America/Recife")` — UTC-3 fixo, RN não tem horário de verão). **Não voltar a usar `date.today()` neste arquivo.**

**Códigos** (`_RE_CODIGO_DIA`, `_codigo_dia_casa`): `D` todo dia, `DU` só dias úteis, `A` passa para amanhã, branco só hoje.

O `A` não copia nada nem depende de rotina noturna: `_codigo_dia_casa` faz a tarefa aparecer no dia em que nasceu **e em `dia_inicio + 1`**, e só. É essa definição que já impede o giro infinito — não existe "amanhã do amanhã".

Duas travas em `_checar_amanha()`, aplicadas em `agenda_dia_criar` e `agenda_dia_salvar`:

| Trava | Regra |
|---|---|
| `LIMITE_AMANHA` = 3 | no máximo 3 tarefas com `A` por dia |
| `ERRO_JA_GIRADA` | tarefa com `dia_inicio < hoje` já veio de ontem e não gira de novo — checado **mesmo quando o código não mudou**, senão marcar `A` outra vez seria um silêncio que o usuário leria como sucesso |

Salvar o texto de uma tarefa que já é `A` não passa pelo limite (`conferir_limite=False`), senão editar a própria tarefa daria erro.

> **Armadilha ao editar `agenda_dia_salvar`**: `mudou_codigo` aparece **antes**, em `agenda_recorrente_salvar`. Um `replace` no primeiro casamento põe o código na função errada e o teste passa reto — foi o que aconteceu na primeira versão desta trava.

### Hashtag do projeto (programação do dia → tarefas eventuais)

Cada projeto tem uma **hashtag** (`agenda_projetos.hashtag`, `migrations/adicionar_hashtag_projetos_agenda.sql`), única por usuário — PS pessoal, VL Vilela, LC Lucena, 30 (30 Set). Tarefa do dia escrita como `livro Eduardo #PS` pertence àquele projeto.

Na **virada do dia**, tarefa com hashtag que não foi concluída e não tem código para segurá-la (`D`, `DU`, ou `A` ainda valendo) vira **tarefa eventual** do projeto, na **primeira posição** e em **vermelho** (`agenda_proj_tarefas.destaque`). Programada para um dia e não feita — é isso que a cor diz.

- Roda em `_despejar_tarefas_com_hashtag`, na **abertura da agenda** — não há rotina noturna. `agenda_dia_tarefas.migrada_em` faz a varredura ser idempotente: cada tarefa é despejada uma vez só.
- `_ultimo_dia_tarefa` decide quando a tarefa deixou de aparecer: branco = `dia_inicio`, `A` = `dia_inicio + 1`, `D`/`DU` = nunca (só `dia_fim`).
- Hashtag sem projeto correspondente não despeja nada — a tarefa fica onde está.
- Cadastrada no modal ⚙ Projetos, ao lado do nome; hashtag repetida é recusada (`ERRO_HASHTAG_REPETIDA`, mais índice único parcial no banco).

**Erro na tela**: nada de `alert()` do navegador. A mensagem sai em `#dia-erro` (`mostrarErroDia`), no mesmo padrão do erro do journal (texto vermelho no próprio bloco, some sozinho).

**Dica dos códigos** (`mostrarDicaDia`): caixinha escura ao focar o campo, listando as opções — antes só se descobria errando.

**Seta ↓** por linha (`mandarParaOFimDia` → `POST /agenda/dia/mover-fim`): despriorizar sem apagar e redigitar, pondo a maior `ordem` na tarefa.

### Destino do compromisso de horário (slots da ⚙ de cada turno)

Cada slot tem `situacao` no JSON de `agenda_blocos.slots`: vazio, `cumprido` ou `cancelado` (`SITUACOES_SLOT`; `agenda_salvar_slots` só aceita esses dois e descarta qualquer outra chave que venha na requisição).

| No modal | Na célula |
|---|---|
| ✔ | riscado em **verde** — foi cumprido |
| C | riscado em **vermelho** — foi cancelado, mas **fica registrado** |
| × | sai de vez |

`C` **não é excluir**: o compromisso que o outro lado desmarcou continua na agenda como registro do que estava combinado. Os dois estados se excluem entre si (`marcarSlot`) — um compromisso teve um destino só —, e clicar de novo no que já está marcado volta a linha ao normal.

- **Bug corrigido** em `templates/canivete/financas_pessoais/lancar.html`: o botão Excluir fechava o modal **antes** de montar a requisição, e `fecharModal()` zerava a variável do id — ia `id_excluir` vazio, o servidor não apagava nada mas respondia `ok`, e a linha sumia só da tela. Guardar o id numa variável local antes de fechar o modal.

---

## Pendente / próximos passos

1. Investigar/preencher o gap de **30-31/05/2026** no seed de Saldos (precisa das planilhas originais).
2. Conferir se sobraram **zeros espúrios** em `valores_informados`/`saldos_*` gravados antes da correção do bug de digitação.

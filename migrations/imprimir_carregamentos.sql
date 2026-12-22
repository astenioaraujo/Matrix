-- Imprimir Carregamentos (22/12/2026). Re-executável.

-- Identidade da empresa nas folhas impressas. logo = caminho no bucket
-- "logos-empresas" (sempre reduzido); faixa_impressao = frase do topo da folha.
-- Sem tela por enquanto: muda-se no banco.
ALTER TABLE public.empresas ADD COLUMN IF NOT EXISTS logo character varying;
ALTER TABLE public.empresas ADD COLUMN IF NOT EXISTS faixa_impressao character varying;
UPDATE public.empresas SET faixa_impressao = 'DEUS É FIEL'
 WHERE cod_empresa = 'EMP010' AND faixa_impressao IS NULL;

-- Base, terminal e tipo de frete eram escritos dentro da observação.
ALTER TABLE public.logistica_carregamentos ADD COLUMN IF NOT EXISTS base character varying;
ALTER TABLE public.logistica_carregamentos ADD COLUMN IF NOT EXISTS terminal character varying;
ALTER TABLE public.logistica_carregamentos ADD COLUMN IF NOT EXISTS tipo_frete character varying;

-- Preenche os antigos com o que a própria observação diz (a observação fica).
UPDATE public.logistica_carregamentos
   SET base = upper(substring(observacao from '(?i)\m(suape|cabedelo)\M'))
 WHERE base IS NULL AND observacao ~* '\m(suape|cabedelo)\M';
UPDATE public.logistica_carregamentos
   SET tipo_frete = upper(substring(observacao from '(?i)\m(fob|cif)\M'))
 WHERE tipo_frete IS NULL AND observacao ~* '\m(fob|cif)\M';
UPDATE public.logistica_carregamentos
   SET terminal = upper(substring(observacao from '(?i)terminal: *(\w+)'))
 WHERE terminal IS NULL AND observacao ~* 'terminal: *\w+';

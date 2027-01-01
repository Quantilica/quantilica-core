# Changelog

Todas as mudanças notáveis deste projeto serão documentadas neste arquivo.

O formato segue [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/),
e este projeto adere ao [Semantic Versioning](https://semver.org/lang/pt-BR/).

## [0.47.0] - 2027-01-01

### Corrigido

- **Arquivo compactado ruim sai como `StorageError` em `decompress_archive` e `extracted_archive`.** TAR.GZ ou TAR.XZ truncado levantava `EOFError`; ZIP com dados estragados, `zlib.error`, `lzma.LZMAError` ou `OSError`; membro cifrado, `RuntimeError`; método de compressão que o Python não lê, `NotImplementedError`. Todos saem agora como `StorageError`, com a exceção original em `__cause__`. O do arquivo truncado continua sendo também um `EOFError`; quem capturava os outros tipos precisa capturar `StorageError`. Erro do sistema (disco cheio, permissão, E/S) continua subindo como `OSError`, inclusive o de leitura do próprio arquivo compactado; no 7-Zip, disco cheio e erro de E/S na gravação só são reconhecidos quando a mensagem dele traz o `errno` (Linux e macOS), e nos demais casos saem como `StorageError`.
- **Extração que falha na leitura do arquivo não mexe no `output_dir`.** `decompress_archive` extrai numa pasta oculta própria dentro do destino (`.quantilica_partial_*`) e só depois de ler o arquivo inteiro move cada item para o lugar (`os.replace`). Arquivo estragado, membro recusado ou erro durante a extração deixam o destino como estava, inclusive o arquivo antigo que seria sobrescrito, e não afetam o que outra extração gravou na mesma pasta. Antes do primeiro item movido são conferidos conflito entre arquivo e pasta, link que sai do destino e permissão de escrita nas pastas e, em ZIP e TAR, nos arquivos. A conferência não prevê tudo (link para um alvo cuja pasta não existe, pasta sem escrita alcançada por um link, arquivo que é ponto de montagem, mudança no destino no meio do caminho): nesses casos a falha acontece durante os movimentos, que não são atômicos em conjunto. Os itens já movidos ficam, e o erro leva uma nota com a contagem. Duas extrações que criam a mesma subpasta têm o conteúdo juntado. Um processo morto à força deixa a pasta oculta, que `LocalStorage.list`, `list_dataset_ids` e `lake_parquet_files` ignoram.
- **Mudanças que acompanham a pasta provisória:** é preciso permissão de escrita no próprio `output_dir`, mesmo que o arquivo só grave em subpastas; arquivo sobrescrito vira um arquivo novo (um hardlink para o antigo continua com o conteúdo antigo, e atributos estendidos não são herdados; o modo é mantido no ZIP, como antes); em `.7z`/`.rar` o resultado considera só os arquivos extraídos, não os que já estavam no destino; e o 7-Zip deixa de trocar uma pasta vazia do destino por um arquivo de mesmo nome (agora é `StorageError`).
- **`check_payload` recusa com `CorruptPayloadError` o ZIP com dados estragados ou membro cifrado** (antes escapavam `zlib.error`, `lzma.LZMAError` e `RuntimeError`), **deixa subir o erro do sistema** (`OSError` de E/S ou permissão) em vez de chamá-lo de arquivo corrompido, e não levanta mais `UnicodeDecodeError` quando a saída do 7-Zip não é texto válido.
- **TAR com hardlink para um membro que não existe sai como `StorageError`** (antes, `KeyError`).
- **As exceções do pacote sobrevivem a `pickle`**, inclusive de um pool de processos. `HttpStatusError`, `RetryableHttpStatusError`, `MaintenancePageError`, `CircuitOpenError` e `RetryError` falhavam ao ser reconstruídas, e `DocFormatError` voltava com `problems` trocado pela mensagem. Vale também para subclasses de `QuantilicaError` com `__init__` próprio; o `__init__` não é chamado de novo na volta. Subclasse que também é `OSError` mantém `errno`, `strerror` e `filename` em `pickle` e `copy`.

### Alterado

- **`quantilica.core.docs` dividido em `docs_base` e `docs_variaveis`, sem mudança de comportamento**; os nomes continuam importáveis de `quantilica.core.docs`.

## [0.46.0] - 2027-01-01

### Alterado

- **`quantilica.core.http` e `quantilica.core.files` foram divididos em módulos por assunto** (`http_base`, `http_policy`, `http_host_traffic`, `http_reads`, `http_downloads_api`, `http_sidecar`, `http_freshness`, `http_zip`, `http_async` e `files_extract`), sem mudança de comportamento. Tudo o que era importável de `http` e de `files` continua sendo, e é o mesmo objeto; as classes e funções públicas mantêm o `__module__` antigo, e os nomes de logger não mudam. Um `monkeypatch` nesses dois módulos sobre um nome usado por código que mudou de arquivo, no todo (`async_retry_call`) ou em parte (`retry_call`, `time`, `_find_7z`), precisa apontar também para o módulo novo; trocar um atributo do próprio módulo usado (`http.httpx2.Client`, `http.time.sleep`) continua valendo.

### Segurança

- **`decompress_archive` e `extracted_archive` não devolvem mais um caminho fora do destino em TAR com membro de caminho absoluto.** O membro `/etc/hostname` era gravado dentro do destino, como deve ser, mas o caminho devolvido era o `/etc/hostname` da própria máquina, e quem chama lia o arquivo errado. Agora o caminho devolvido é o do arquivo extraído. ZIP e 7z não tinham o problema.

### Descontinuado

- **`AsyncHttpClient.download_with_manifest` emite `DeprecationWarning` quando usado** e será removido na próxima versão MAJOR. Use `HttpClient.download_with_manifest`; em código assíncrono, chame-o com `asyncio.to_thread` (cancelar a tarefa não interrompe o download já em andamento na thread). O comportamento não muda até a remoção, e o restante do `AsyncHttpClient` continua.

## [0.45.0] - 2026-12-31

### Descontinuado

- **`FileCache`, `EnvSettings` e `FtpFreshnessProbe` emitem `DeprecationWarning` quando usados** (importar não avisa) e serão removidos na próxima versão MAJOR, junto com o tipo `CacheEntry`, que só serve ao `FileCache`. Ninguém no ecossistema os usa. No lugar de `EnvSettings`, leia `os.environ` (`load_dotenv` continua); os outros não têm substituto. Os três saem da documentação pública.

### Corrigido

- **`standalone_main` sem `argv` volta a expandir os argumentos no Windows.** A CLI autônoma passava a lista de `sys.argv` pronta ao app, e o click só expande `~`, variáveis de ambiente e curingas quando ele mesmo lê a linha de comando.

## [0.44.0] - 2026-12-30

### Adicionado

- **`download_with_manifest(target_for_last_modified=...)`: o carimbo do nome pelo arquivo baixado, e o bruto que não se sobrescreve.** Opcional, desligado por padrão (sem ele nada muda: nomes, requisições, manifesto e saída são os de antes, conferido contra a 0.43.0 em 1.500 sequências aleatórias; o cliente assíncrono não o recebe). O valor é uma função que recebe o `Last-Modified` da resposta do GET (um `datetime` com fuso) e devolve o destino final. Quem monta o nome com a data de uma consulta anterior (o HEAD) grava a edição nova com o nome da velha quando a fonte regrava o arquivo entre a consulta e o GET e, se o nome já existia, apaga a edição anterior. Com a opção, depois que o corpo foi baixado e validado no temporário e antes de ir para o destino, a versão MAIS ALTA do dia (a que `select_current` escolheria; sem hora vale meia-noite) decide: (1) mesmo conteúdo (`sha256`): nada é regravado, vale como "já existe", o manifesto que descreve o dado é preservado (só se completa o que faltava e se registra `verified_at`; ausente ou com o `sha256` de outro conteúdo, é refeito) e o mtime só anda para a frente; (2) outro conteúdo cujo `Last-Modified` próprio (o do `source_meta` do manifesto; o mtime só se não houver) é MAIS NOVO que o da resposta: edição velha servida por uma réplica defasada, nada é gravado, a versão mantida é registrada em log e devolvida, e o teste de frescor não pede de novo uma edição mais velha que a do disco; (3) nos demais casos a edição nova vai a um nome irmão com a hora do próprio `Last-Modified` (`@AAAAMMDDTHHMMSS`), mesmo com o conteúdo igual ao de uma versão anterior do dia (a fonte voltou à edição anterior com data nova, e a vigente tem de ser a que ela serve); (4) se esse irmão também guarda outro conteúdo (um terceiro conteúdo com o mesmo `Last-Modified`), levanta `StorageError` com os dois arquivos e o que fazer (mover ou renomear um deles e baixar de novo), sem apagar nada: é erro de propósito, não há nome honesto para ele. Sem `Last-Modified` no GET vale o destino pedido; a hora do irmão vem do HEAD de frescor e depois da data `"header"` que o chamador passou em `source_modified`; sem data nenhuma, o mesmo conteúdo já gravado na família do arquivo é devolvido sem gravar nada (e só então vale a hora do `Date`/relógio). Um arquivo só é substituído com PROVA de corrupção, e só a validação do formato (`expected_format`) prova (um ZIP truncado); sem `expected_format` nenhum arquivo é substituído, e um manifesto que apenas discorda do dado (outro `sha256`, tamanho maior) não prova nada. Só `CorruptPayloadError` e `zipfile.BadZipFile` viram "corrompido": erro de E/S na leitura sobe. Um manifesto que sobrou sem o arquivo (retenção só do sidecar) também conta: ocupa o nome se tem outro `sha256` e a data dele decide se o que chegou é uma edição velha (no download e no teste de frescor). O mtime só decide isso quando cai no dia do carimbo do nome. O descarte da edição velha sai como AVISO (nomes, datas e tamanhos): é o único caso em que uma republicação real da fonte com data anterior no mesmo dia não é guardada. A troca para o nome final usa `os.link` (falha se o destino existe): dois processos no mesmo destino não se sobrescrevem, e o ocupante é reavaliado; em sistema de arquivos sem hard link cai para `os.replace` depois de conferir que o destino não existe, com uma janela curta de corrida. O manifesto (`path`, `sha256`, `source_meta`) descreve o arquivo no nome final, que é o caminho devolvido; uma queda entre o dado e o manifesto deixa o dado sem ele (ou com o anterior) até um download posterior do mesmo dia refazê-lo. O teste de frescor também olha o nome do `Last-Modified` do HEAD, o irmão com hora e a versão mais alta do dia, para a edição já baixada não ser baixada de novo. Retomada por `Range`, `expected_format`, `expected_size`, `deduplicate_by_sha256` (vale no nome final) e a limpeza dos temporários seguem como antes.
- **`quantilica.core.lake.timed_version_path(path, modified)`:** o irmão de `path` com o carimbo de hora de `modified` (`x@20261222.zip` e `2026-12-22T03:54:48Z` dão `x@20261222T035448.zip`; sem carimbo, ele é acrescentado antes da extensão). `select_current` já escolhe a edição com hora como a vigente do dia.

## [0.43.0] - 2026-12-28

### Adicionado

- **`quantilica.core.catalog`: o catálogo que os fetchers copiavam.** `DatasetEntry` (base dataclass, `source` obrigatório; o fetcher a estende por subclasse para fixar o `source` e acrescentar campos), `GroupInfo` (genérico no tipo da entrada), `static_dataset`, `annual_datasets`, `monthly_datasets` e `expand_group(key, groups, aliases)`. A ordem dos campos e o `to_dict` são os da cópia local que os fetchers mantinham, então trocar a cópia pela importação não muda o plano JSON. Os construtores montam a classe de `entry_cls` (obrigatório) e repassam à entrada os campos que a subclasse acrescenta; o fetcher fixa a sua classe com `functools.partial`. `expand_group` aceita apelido que aponta para um grupo só (`str`) ou para uma lista. A base serve as cópias que têm `base_id`; entradas sem `base_id` ou em outro formato seguem com a classe própria. O `DatasetEntry` de `quantilica.core.registry` não muda.
- **`quantilica.core.client.default_client(*, min_timeout=None)`:** o cliente HTTP padrão do ecossistema (cabeçalhos de navegador, cinco tentativas, verificação TLS e as variáveis `QUANTILICA_*`), antes só disponível no `quantilica-cli`. `min_timeout` é um piso do prazo para fontes lentas e só vale quando `QUANTILICA_HTTP_TIMEOUT` não está definida.
- **`.rar` entra na validação de payload.** `check_payload` passa a recusar um `.rar` que é página HTML (portal que responde 200 com "Request Rejected") ou que não começa pela assinatura RAR (`Rar!\x1a\x07`, RAR 4 e RAR 5); antes o sufixo não era conferido e o arquivo era promovido. A integridade do conteúdo não é testada (um 7-Zip sem codec RAR recusaria um RAR válido), só a assinatura. `ExpectedFormat` ganha `"rar"` e `expected_format_for_path("x.rar")` devolve `"rar"`, então quem passa o formato inferido do nome a `download_with_manifest(expected_format=...)` passa a ter o `.rar` conferido por `validate_payload_signature`.
- **`converter_contract_version(converter)`, versão opcional do contrato do conversor.** Lê o atributo `contract_version` (de classe, de instância ou de módulo) do objeto registrado em `quantilica.lake` e devolve o inteiro, ou `None` quando o conversor não o declara; `LakeConverter` continua satisfeito por conversor sem o atributo (`isinstance`). Valor que não é `int` puro maior ou igual a 1 (`0`, negativos, `'1'`, `1.0`, `True`) levanta `ValueError` com o `source_id`. Reexportada em `quantilica.core`; `converter_inventory` não muda.
- **Submódulo `quantilica.core.ledger_contract` e extra opcional `ledger-contract`.** Fonte única dos modelos de pedido da API do ledger (`RunIn`, `RunClose`, `BatchItem`, `PlanItem`, `LookupIn`, `LeaseAcquire`, `LeaseRenew`, `ShaExclusionIn`, `PathExclusionIn`, `ExceptionIn`, `ExceptionImportIn`), com as mesmas validações do portal (fuso nas datas, janela da data de evento, par verificado/caminho na réplica, texto sem NUL, sem substituto UTF-16 isolado e JSON sem NaN/Infinity). Traz também `check_json_text`, `versioned_path`, `is_versioned` e `Limits`/`DEFAULT_LIMITS` (200 itens por lote, teto rígido de 500). O submódulo não é importado por `quantilica.core`: `limits` e as regras de texto funcionam sem `pydantic`; os modelos exigem o extra `ledger-contract` (`pydantic>=2.5`) e, sem ele, dão uma mensagem de instalação clara.
- **`ledger_contract`: respostas, erros e parâmetros de query.** `responses` traz um modelo por rota da API do ledger (execuções, plano e gravação do lote, concessões, consulta do plano, plano por fonte, vigentes de uma e de várias fontes, última versão, órfãos, exclusões e exceções), todos com `extra="forbid"`; `problems` traz `ProblemDetails`, `PROBLEM_TYPES` e a base dos `type`; `query` traz um modelo por rota com parâmetros de query e de caminho, com os limites do portal (`limit` de 1 a 50.000, `view`, `with`, `signature` até 128, `after` até 4.096, `sources` até 2.000 e não vazio, sem NUL). Resolvidos sob demanda como os modelos de pedido.

### Corrigido

- **`check_payload` confere a assinatura de um `.7z` mesmo sem 7-Zip instalado.** Sem o binário a conferência era pulada por inteiro; agora um `.7z` que não começa por `7z\xbc\xaf\x27\x1c` é `CorruptPayloadError` (o teste `7z t` continua só quando há binário).
- **`decompress_archive` usa o mesmo 7-Zip que `check_payload` encontra.** A extração chamava sempre `7z`; numa máquina que só tem `7zz` ou `7za` a validação achava o binário e a extração falhava com "binário 7z não instalado". Agora usa o primeiro de `7z`, `7zz` e `7za` no `PATH`, e o processo não herda o stdin.
- **Mensagem de `.rar` que o 7-Zip não abre.** Se a extração de um `.rar` falha com "Cannot open the file as archive" (build do 7-Zip sem codec RAR), o erro passa a dizer que o codec pode estar faltando e sugere o 7-Zip com RAR ou converter o arquivo, em vez de só repetir a saída da ferramenta.

## [0.42.0] - 2026-12-25

### Adicionado

- **`"telecomunicacoes"` no vocabulário `DOCS_PASTAS`** (a seção de telecomunicações em `docs/docs/fontes/`). Um registro do ecossistema com `docs_pasta = "telecomunicacoes"` passa a carregar em `carrega_registro_ecossistema`; é a pasta do `anatel-fetcher`. O vocabulário só cresce (os valores anteriores e a mensagem de recusa de um valor fora dele não mudam, e a lista da mensagem passa a incluir o novo).

## [0.41.0] - 2026-12-25

> **Quebra de contrato (versão minor, como pede o 0.x):** (1) `AsyncHttpClient(host_policies=..., min_interval=...)` com política não vazia ou `min_interval > 0` passa a levantar `ValueError` (antes aceitava e ignorava); (2) `request()` com `HostPolicy.deadline` estourado passa a levantar `DeadlineExceededError`, que **não** é repetida, no lugar de `TimeoutError`, que era repetida até esgotar `attempts` (quem capturava `TimeoutError` desse prazo precisa capturar `DeadlineExceededError`). Nenhum consumidor do ecossistema é afetado pelo (1) (nenhum passa política ao assíncrono).

### Adicionado

- **`DeadlineExceededError` exportada por `quantilica.core`**, como as demais exceções (já existia em `quantilica.core.exceptions`, usada só pelo download).
- **`CircuitBreaker.peek()`**: consulta o estado sem tomar a sonda (quantos segundos faltam, `0.0` se fechado). `HostGuard.acquire` a usa para reconsultar o disjuntor depois de dormir.
- **`HostGuard.register_reply(ticket)`**: resposta real que não é sucesso (um `4xx` que a política ignora).
- **Parâmetro `ticket` em `CircuitBreaker.record_success`/`record_failure` e em `HostGuard.register_ok`/`register_down`**: o pedido diz se é a sonda do meio-aberto. Sem `ticket` (a API de antes) o chamador é tomado por sonda quando há uma em voo.

### Alterado

- **`HostPolicy.deadline` em `request()` conta desde o início da chamada e levanta `DeadlineExceededError`.** O prazo cobre todas as tentativas, as esperas e o ritmo do host (antes media só o envio de cada tentativa). Uma espera entre tentativas que não cabe no tempo que falta não é dormida: a chamada termina na hora com o erro. A resposta que chega depois do prazo é descartada para o chamador, mas ainda é registrada no host (um `429` tardio pausa o host; um `405` tardio conta no disjuntor). Uma sonda cortada pelo prazo não conta como falha do servidor. Ver a nota de quebra de contrato acima.
- **As chaves de `host_policies` são normalizadas com `.lower()` no construtor** (a chave `"API.Example.com"` agora vale). Quem acrescenta chave depois (`client.host_policies[host] = ...`) deve usá-la já em minúsculas. A porta e o esquema não fazem parte da chave: `http://h:8080` e `https://h` dividem política e estado.
- **Redirecionamento entre hosts com política: o host pedido recebe sempre o desfecho; o host que respondeu o recebe também.** O disjuntor e a pausa de `429` que seguram o tráfego são os do host pedido, então um portal que redireciona para um CDN que responde `405` ou `429` abre o disjuntor e entra em pausa (o CDN também, sem sonda). O host que respondeu é o único destinatário quando o host pedido não tem política. Declare a política no host que você realmente pede.
- **`AsyncHttpClient` recusa `host_policies` e `min_interval` acima de zero com `ValueError`.** O cliente assíncrono nunca leu a política do host (sem disjuntor, balde de fichas, pausa de 429, espaçamento, `max_concurrency`, `max_redirects` nem `deadline`), mas aceitava os dois parâmetros e os ignorava em silêncio. Nenhum consumidor conhecido os passava (os fetchers criam `AsyncHttpClient(timeout=...)` ou só recebem um cliente pronto); quem precisar de política num host usa `HttpClient`. `host_policies={}` e `min_interval=0` seguem aceitos. As docstrings de `HostPolicy` e do cliente assíncrono dizem isso.
- **Para quem usa `breaker_threshold > 0`, o disjuntor muda assim:**
  - Um `4xx` fora de `breaker_statuses` (`404`, `400`, `403` sem página de bloqueio) com o disjuntor fechado passa a ser **neutro**: antes contava como sucesso e zerava a contagem (um `405` e um `404` alternados nunca abriam o disjuntor). Agora não conta falha nem zera a contagem. A **sonda** do meio-aberto que recebe um `4xx` desses **fecha** o disjuntor (o servidor responde normalmente); um `403` com página de bloqueio reconhecida em `request()` é falha, e o `403` de um `stream()` (corpo não lido) deixa a sonda sem veredito. Só `2xx`/`3xx` contam como sucesso. Um `5xx` fora de `breaker_statuses` e sem página HTML de manutenção continua não abrindo o disjuntor (liste `502`/`503` em `breaker_statuses` para contá-los).
  - Uma **chamada lógica conta no máximo uma falha por host**, por mais tentativas que faça: `request()` (e o par `HEAD`/`GET` de `head_or_get`), `get_bytes(progress=...)` e `download_with_manifest` (todas as tentativas e retomadas). Cada chamada direta a `stream()` é uma chamada lógica. Antes, `get()` com `attempts=5` e `breaker_threshold=3` abria o disjuntor sozinho (e, por `stream`, um único download também). O número de tentativas e as exceções entregues não mudam.
  - Um `429` listado em `breaker_statuses` agora conta como falha (era ignorado: o retorno antecipado do `429` pulava o disjuntor). A pausa do host (`backoff_base`) continua igual.
  - Só a sonda fecha ou reabre um disjuntor aberto ou meio-aberto: o sucesso ou a falha tardia de um pedido que já estava em voo quando ele abriu não muda nada (antes a falha tardia regravava o instante de abertura e esticava o `breaker_cooldown`, e o sucesso tardio fechava o disjuntor no meio da sonda).
  - Quem esperou a pausa do `429` ou o balde de fichas consulta o disjuntor de novo antes de enviar, sem tomar uma segunda sonda; se ele abriu enquanto dormia, recebe `CircuitOpenError`.
  - `stream()` que recebe `2xx` com `Content-Type: text/html` numa URL que não parece página (`.zip`, `.csv`, caminho de API) conta como neutro, não como sucesso (não lê o corpo, então não confirma a manutenção), **também para a sonda**: se só chegarem respostas assim, o disjuntor fica meio-aberto deixando passar uma requisição por vez (as outras recebem `CircuitOpenError`) até uma resposta conclusiva. Era sucesso e zerava a contagem.

### Corrigido

- **`download_with_manifest` não tenta o GET quando o HEAD de frescor não conseguiu conectar.** Desde o 0.39.0 um HEAD que esgotava as tentativas valia como "sem informação" e o GET era pedido; contra uma fonte fora do ar isso levava cada arquivo de 7 para 12 requisições antes de falhar. Agora, se **todas** as tentativas do HEAD falharam por não conectar (`httpx2.ConnectError`, que cobre recusa, rede fora e falha de resolução de nome ou do TLS, ou `httpx2.ConnectTimeout`), o download termina na hora com `RetryError` ("The source did not accept a connection on the freshness check (HEAD)..."), sem GET, sem gravar nada e sem tocar no arquivo, no manifesto ou no parcial que já existam; vale também com `force=True` e na versão assíncrona. Com o disjuntor do host aberto (`CircuitOpenError` no HEAD) o erro sobe igual, porque o próprio GET seria recusado. Continuam seguindo para o GET, como no 0.39.0, o HEAD com 5xx (inclusive 503), 4xx, `ReadTimeout`, `RemoteProtocolError` e resposta inválida, e o HEAD em que ao menos uma tentativa conectou. Para isso `RetryError` ganhou o atributo `errors` (a exceção de cada tentativa, em ordem; vazio quando o erro não vem de um laço de tentativas esgotado). No dourado, o cenário `novo_head_erro_de_conexao_esgota_e_segue_para_o_get` virou `novo_head_erro_de_conexao_esgota_e_aborta_sem_get` (síncrono e assíncrono); os demais não mudam.
- **`AsyncHttpClient.request` obedece o `Retry-After`, e recusa de cara o que passa de `retry_after_max`.** Antes ignorava o cabeçalho e esperava o atraso exponencial (um `429` com `Retry-After: 30` esperava 1 s); agora espera o que o servidor pediu e, se for maior que o `retry_after_max` do cliente (15 min por padrão), levanta `RetryError` sem esperar, como o síncrono. Alcança o `head` e os métodos que usam `request`; o laço do download assíncrono, que é próprio, não muda.
- **`Retry-After` não finito ou absurdo não bloqueia mais o host.** `inf`, `nan`, `1e308` e datas além de 30 dias passam a valer como ausência de cabeçalho (antes, com `retry_after_max=None` e `backoff_base`, `inf` pausava o host para sempre e `1e308` estourava o `sleep`). Negativo e data passada seguem valendo `0`.
- **Marcadores de bloqueio: "human verification" e "captcha"** entram na detecção de página HTML de manutenção/WAF (`looks_like_maintenance_html`), sob as mesmas condições estritas de antes.

## [0.40.1] - 2026-12-24

### Corrigido

- **As marcas do sidecar importadas de `quantilica.core.manifests` voltam a ser reconhecidas pelo verificador de tipos.** Na 0.40.0 elas passaram para o módulo `sidecar` e eram reexportadas sem o marcar (`X as X`); o pyright dos fetchers reprovava cada import (`"manifest_sidecar_path" is not exported from module`). Em execução nada mudava.

## [0.40.0] - 2026-12-24

### Adicionado

- **`quantilica.core.standalone`: a casca da CLI autônoma dos fetchers.** `load_host_app("<pacote>.plugin")` importa o `app` do plugin e devolve `(None, erro)` quando o `ImportError` é de `typer`, `rich` ou `quantilica` (host ausente); qualquer outro `ImportError` propaga. `standalone_main(app, erro, install_name=..., argv=None)` imprime a instrução `quantilica install <nome>` em `stderr` e sai com 1 quando o host falta, repassa o `argv` ao `app` sem alterar `sys.argv` e traduz `KeyboardInterrupt` em saída 130. É o arquivo `cli.py` que cada fetcher copiava, em uma só implementação; o módulo não importa `typer`, `rich` nem `quantilica.cli`.
- **`quantilica.core.lazy_convert.lazy_lake_convert(pacote, install_name=...)`: o `convert` do plugin do fetcher.** Devolve a função `convert(input_dir, lake_dir, *, dataset=None, force=False)` que importa `<pacote>.lake` só ao rodar, traduz o `ImportError` do extra `analysis` ausente em `quantilica install <nome> --extra analysis` e chama `lake.converter.convert(..., datasets=dataset, force=force)`. A assinatura é a que o `FetcherApp.command_convert` inspeciona. Substitui as 28 cópias do `convert` de `plugin.py`.
- **`quantilica.core.testing.FetcherKitTests`: os quatro testes de molde do fetcher, em uma classe.** Identidade declarada (`FetcherInfo`, distribuição e repositório `<id>-fetcher`), import guard da CLI autônoma (host ausente: `app` vira `None`, `main()` sai com 1 e manda `quantilica install`; `ImportError` de fora do host propaga), import guard do `convert` sem o extra `analysis` e documentação dos dados (`assert_fetcher_docs`). O fetcher herda a classe e declara `package` e `source_id`; `docs_strict`, `extra_doc_datasets`, `install_name`, `fetcher_attr` e `check_docs` cobrem as variações. Substitui `test_registry_info.py`, `test_cli_import_guard.py`, `test_convert_import_guard.py` e `test_docs.py` copiados em 27 a 30 fetchers. O módulo importa `pytest` (só os testes o usam).

### Alterado

- **As marcas do sidecar (`verified_at`, `confirmed_urls`) vivem no módulo interno `sidecar`, sem mudança de comportamento.** `mark_sidecar_verified`, `read_sidecar_verified_at`, `manifest_sidecar_path`, `parse_remote_datetime`, `MANIFEST_SIDECAR_SUFFIX`, `VERIFIED_AT_KEY` e os nomes novos de `confirmed_urls` passam a ser definidos em `quantilica.core.sidecar` e continuam importáveis de `quantilica.core.manifests`. Assinaturas, exceções e formato do sidecar são os mesmos.

### Corrigido

- **Endereço novo para conteúdo já guardado passa a ser registrado.** Com `deduplicate_by_sha256=True`, quando o download idêntico vem de um endereço que nenhum sidecar do arquivo descreve (a fonte publicou os mesmos bytes sob outro nome e nenhuma captura saiu dele), quem planeja a coleta seguinte não achava a confirmação e pedia o download do mesmo item toda rodada. Agora o sidecar da versão mantida ganha a chave `confirmed_urls` (`{endereço: ISO 8601 UTC}`, a hora da última confirmação por aquele endereço), sem tocar em `url` nem em `source_meta`: o registro de qual endereço capturou a versão fica como estava. O endereço só entra se o sidecar mantido registra o `sha256` do conteúdo baixado (sidecar nunca descreve dado que não é o seu), a hora só avança, o mapa guarda no máximo 16 endereços (os confirmados mais recentemente) e o sidecar conserva o mtime e as permissões. Sidecars antigos, sem a chave, continuam válidos e leitores que não a conhecem a ignoram. Novas `quantilica.core.manifests.mark_sidecar_url_confirmed`, `read_sidecar_confirmed_urls`, `confirmed_urls_of`, `CONFIRMED_URLS_KEY` e `MAX_CONFIRMED_URLS`.

## [0.39.0] - 2026-12-24

### Adicionado

- **O guarda de documentação entende a série anual do contrato de colunas.** Uma `[[coluna]]` com `anos = [primeiro, ultimo]` e `{ano}` em `nome` (e em `nome_na_fonte` e `descricao`) vale para uma coluna por ano de quatro dígitos dentro da faixa. `ler_contratos` a lê como `ColunaContrato` com o campo novo `anos`; `check_fetcher_docs` considera coberta, e com a descrição da série, toda coluna do `<id>.schema.json` cujo nome sai do modelo com ano dentro de `anos`, e recusa a série que não cobre nenhuma coluna do esquema (a mensagem traz o modelo, por exemplo `valor_ano_{ano}`). Coluna do esquema com a forma do modelo e ano fora de `anos` segue em "colunas do esquema que não estão no contrato". `gerar_tabela_variaveis` escreve uma linha por ano presente no esquema, em ordem crescente e na posição da série, com o ano no nome, na fonte e na descrição (sem esquema, a linha é o modelo). Série mal definida (`anos` que não são dois inteiros de quatro dígitos em ordem, `{ano}` ausente ou repetido em `nome` ou em `nome_na_fonte`, `{ano}` numa coluna sem `anos`, série declarada duas vezes com o mesmo modelo, coluna comum que a série também produziria) vira o problema "contrato de colunas inválido", como o TOML ilegível. Contrato sem `anos` não muda.

### Alterado

- **`HttpClient.download_with_manifest` dividido em etapas, sem mudança de comportamento.** O frescor (HEAD), a retomada com `Range`, a recepção e a conferência do corpo, a deduplicação por sha256 e a gravação do manifesto e do sidecar passam a ser feitas por funções pequenas no módulo interno `http_download`. A assinatura, as exceções, o texto das mensagens, a ordem das requisições e o formato do manifesto e do sidecar continuam os mesmos; nada muda para quem usa.
- **`AsyncHttpClient.download_with_manifest` dividido em etapas, sem mudança de comportamento.** Como na versão síncrona, o frescor (HEAD), a retomada com `Range`, a recepção e a conferência do corpo e a gravação do manifesto passam a ser feitas por funções pequenas, no módulo interno `http_download_async`, que reusa as etapas comuns de `http_download`. A assinatura, as exceções, o texto das mensagens, a ordem das requisições e o formato do manifesto e do sidecar continuam os mesmos; nada muda para quem usa.
- **`quantilica.core.docs` dividido em módulos menores, sem mudança de comportamento.** A leitura do cabeçalho das páginas (`parse_dataset_page`) e a verificação da pasta `docs/` (`check_fetcher_docs`) passam a ser feitas em etapas nos módulos internos `docs_cabecalho` e `docs_checagem`. A API pública de `quantilica.core.docs`, o texto e a ordem das mensagens e as exceções continuam os mesmos; nada muda para quem usa.
- **`check_fetcher_docs`: removido um ramo que nunca executava.** Um teste de estado do `lake` repetia o que `parse_dataset_page` já garante (só `convertido`, `parcial`, `so-bruto` e `catalogado` passam). Sem mudança de comportamento: as mensagens e a ordem são as mesmas.

### Corrigido

- **Erro de rede no `RETR` do `FtpClient.download_with_manifest` entra na política de tentativas.** Um `TimeoutError` ao abrir a conexão de dados (ou um `ConnectionResetError` no meio da transferência) era embrulhado em `StorageError("Could not write stream atomically: ...")` por `write_stream_atomic` e nunca repetido: cada arquivo tinha uma tentativa só, e a mensagem acusava o disco quando o defeito era a rede. Agora o erro vindo do `RETR` é repetido até `attempts` vezes, com o recuo de sempre; esgotadas as tentativas, sobe `FetchError("Could not download ftp://<host>/<caminho> after N attempt(s)")`, com o erro de rede como causa. Erro real de disco (sem espaço, permissão) continua `StorageError` e não é repetido, e o temporário não sobra em nenhum dos casos. Para isso `write_stream_atomic` ganhou o parâmetro opcional `propagate_source_errors` (padrão `False`, o comportamento de antes): com `True`, o `OSError` da origem do stream passa sem embrulho e só a falha de gravação, de `fsync`, de validação ou de troca do arquivo vira `StorageError`.
- **`download_with_manifest` não aborta mais quando só o HEAD de frescor falha.** Um HEAD que continuava dando 5xx, erro de conexão ou tempo esgotado depois de todas as tentativas levantava `RetryError` e o arquivo nem chegava a ser pedido, embora o HEAD seja só consultivo. Agora esse HEAD vale como "sem informação": o download segue para o GET (também na versão assíncrona), e, se o GET falhar, vale o erro do GET. O HEAD com erro definitivo (404, 403, 410) continua seguindo para o GET, como antes.
- **Download com `Content-Encoding` (gzip, br, deflate) deixa de falhar com `Incomplete download`.** Quando o servidor mandava o corpo comprimido com o `Content-Length` do corpo comprimido, a conferência de tamanho comparava os bytes descomprimidos gravados com o tamanho comprimido e sempre recusava o arquivo. Agora, com `Content-Encoding` diferente de `identity`, o `Content-Length` não é comparado com o que foi gravado (nem registrado em `source_meta.content_length`); `expected_size`, `expected_format` e `expect_header` continuam conferindo, e `size_bytes` e `sha256` do sidecar são os do arquivo em disco. Um corpo codificado interrompido não é mais retomado com `Range` (os deslocamentos são do corpo comprimido): recomeça do zero, gastando uma tentativa. Vale também para `AsyncHttpClient`.
- **Erro de rede no meio do corpo do download entra na política de tentativas.** Um `OSError` ou `TimeoutError` (`ConnectionResetError`, por exemplo) levantado ao ler o corpo virava `StorageError("Could not stream download")` e o download parava na primeira queda, com tentativas sobrando. Agora o erro de leitura é tratado como qualquer outro erro de rede: o download espera, retoma com `Range` quando o servidor aceita (ou recomeça) e respeita `attempts`, `max_resumes` e o prazo do host. Só o erro de escrita no arquivo (sem espaço, permissão) continua sendo `StorageError` na hora, sem repetir. Vale também para `AsyncHttpClient`.
- **Arquivo parcial que some ou muda de tamanho durante a retomada não derruba mais o download.** Com o temporário apagado ou alterado entre duas tentativas, o download terminava em `StorageError("Incomplete download")` (na versão assíncrona, pior: gravava só o resto do arquivo, sem erro). Agora o parcial é descartado e a transferência recomeça do zero, gastando uma das tentativas que restam; esgotadas elas, o erro é o `IncompleteDownloadError` de sempre. Vale também para `AsyncHttpClient`.
- **O GET do `download_with_manifest` respeita o `Retry-After` do servidor.** Um `429`/`503` com `Retry-After` no GET do download era repetido depois da pausa exponencial, ignorando o que o servidor pediu (diferente das demais requisições do cliente). Agora a pausa é o `Retry-After` e, acima de `retry_after_max` (padrão 15 min), o download falha na hora com `RetryError` dizendo o valor pedido e o limite, sem esperar; `retry_after_max=None` desliga o teto. Sem `Retry-After` (ou com valor inválido) a pausa exponencial continua a mesma. `AsyncHttpClient` não lê `Retry-After` em nenhuma requisição e segue assim.
- **`AsyncHttpClient.download_with_manifest` confere os bytes recebidos com o `Content-Length`.** Com `Content-Length: 1744` e só 900 bytes entregues (ou com mais bytes do que o declarado), o arquivo era promovido como bom e o sidecar gravava o tamanho recebido. Agora a versão assíncrona levanta `StorageError("Incomplete download ...")`, sem repetir, sem promover o arquivo e sem deixar sidecar nem temporário, como a síncrona. Como no cliente síncrono, a conferência não vale para corpo com `Content-Encoding` nem para resposta sem `Content-Length`; numa retomada por `Range`, conta o total (o já baixado mais o `Content-Length` da resposta).

## [0.38.1] - 2026-12-23

### Corrigido

- **`dataset_lock` não espera mais para sempre.** A espera bloqueante ganha `timeout` (padrão `DEFAULT_LOCK_TIMEOUT`, 12 h): passado o prazo, levanta `TimeoutError` com o caminho do `.lock` em vez de travar o job enquanto outro processo segura o `flock`. `timeout=None` mantém a espera sem limite; `blocking=False` não muda.
- **`Retry-After` do servidor tem teto (padrão 15 min).** Um `429`/`503` com `Retry-After: 86400` fazia o job dormir um dia (e, com `HostPolicy(backoff_base=...)`, bloqueava o host inteiro). Agora um `Retry-After` acima de `retry_after_max` (novo parâmetro de `HttpClient` e `AsyncHttpClient`, padrão `DEFAULT_RETRY_AFTER_MAX = 900` s; `None` desliga o teto) não é esperado: a chamada falha na hora com `RetryError` dizendo o valor pedido e o limite, e a pausa do host não é acionada. `retry_call` e `async_retry_call` ganham `max_retry_after` com o mesmo padrão. Valores dentro do teto são respeitados como antes. Quem usa `HostPolicy.backoff_max` maior que 900 s precisa subir `retry_after_max` também.
- **Prazo `HostPolicy.deadline` estourado no download vira `DeadlineExceededError`.** O `TimeoutError` do prazo era capturado pelo `except OSError` do download e reembrulhado como `StorageError("Could not stream download")`, que parecia erro de disco. Agora o download levanta `quantilica.core.exceptions.DeadlineExceededError` (um `FetchError`, com a URL e o prazo na mensagem), que não é `OSError` nem `TimeoutError` e não é repetido, como antes. Os demais `OSError` continuam como `StorageError`.
- **Extração de `.7z`/`.rar` preserva os caminhos dos membros.** `decompress_archive` e `extracted_archive` usavam `7z e`, que achata a árvore e, com `-y`, sobrescrevia em silêncio um membro de mesmo nome em outra pasta (`a/dados.csv` e `b/dados.csv` viravam um só arquivo). Agora usam `7z x`: os dois arquivos são extraídos e o caminho devolvido é o real, possivelmente em subpasta (como já valia para `.zip` e `.tar`). Cada arquivo extraído é conferido contra o destino e o lixo (`__MACOSX/`, `~$*`, `md5_*`, `Thumbs.db`) continua sendo removido.
- **A publicação só sai com os testes verdes e a tag conferida.** O `publish.yml` passa a rodar, antes de compilar e publicar, os mesmos testes do `test.yml` (workflow compartilhado, matriz completa da tag, com o Windows) e a conferir que a tag `vX.Y.Z` é a versão do `pyproject.toml`; `build`, TestPyPI e PyPI só começam depois dos dois. Antes, `Test` e `Publish` disparavam juntos na tag e uma versão podia ir ao PyPI com a suíte vermelha.

## [0.38.0] - 2026-12-22

### Adicionado

- **Perfil mensal do lake pelo período do membro, sem coluna `mes`.** `profile_from_lake` passa a ler o mês de um arquivo agrupado em `ano=AAAA/` também do campo `period` (`"AAAA-MM"`) da entrada do membro em `quantilica.members`, além da coluna de membro `mes`. Serve a datasets cujo Parquet tem a competência como dado (`competencia`, tipo `date`) e nenhuma coluna `mes`, como o SIGTAP: o grupo anual com um membro por mês dá um perfil `"mensal"`, com linhas e nulos exatos somados dos membros do mês (as mesmas regras e a mesma exatidão do `mes` de membro, inclusive `null_counts` por membro). Validações: o ano do `period` tem de ser o do `ano=` do caminho; `period` e `mes` na mesma entrada têm de concordar; formato diferente de `AAAA-MM` ou mês fora de 1-12 levanta `ValueError`; mês em só parte dos membros também. O formato é versionado no rodapé (`quantilica.member_period`, versão `1`; constantes `META_MEMBER_PERIOD`, `MEMBER_PERIOD_VERSION` e `MEMBER_PERIOD_FIELD`): um rodapé com versão maior que a conhecida levanta `ValueError` pedindo a atualização do pacote, em vez de devolver um perfil anual enganoso. Essa recusa existe só em leitor que já conhece a chave: um `quantilica-core` anterior a esta versão ignora `quantilica.member_period` e o `period` e lê o grupo como perfil anual, sem erro nem aviso; por isso o `quantilica-analytics` só pode usar `period` com o piso do `quantilica-core` na versão que trouxer esta leitura. Arquivos e descritores antigos, só com `mes` ou sem nenhum dos dois, são lidos exatamente como antes (perfil e `perfil_sha256` não mudam), e o documento de perfil continua na versão 1.
- **Legenda da seção `Variáveis` derivada do contrato.** `quantilica.core.docs.gerar_legenda_variaveis(contrato)` devolve um texto curto, em português, que explica a tabela de um dataset tipado: o que são `Coluna no lake` e `Na fonte` (inclusive quando a fonte mudou de nome ao longo do tempo), o que o `Tipo` declarado significa (o valor é convertido na carga), quando um valor vira nulo (campo vazio, sentinelas do contrato e valor que não converte, contado no rodapé do Parquet, com falha da carga acima do limite do contrato), a `Unidade / códigos` (só quando o contrato declara alguma) e o `Período`. `atualizar_variaveis(pagina, tabela, legenda=...)` põe o texto logo abaixo do título da seção, entre os marcadores `LEGENDA_INICIO` e `LEGENDA_FIM`: troca o bloco se ele já existe e não mexe na introdução escrita à mão nem na tabela. Sem `legenda` (o padrão) nada muda, e `check_fetcher_docs` continua conferindo só a tabela.

## [0.37.1] - 2026-12-19

### Corrigido

- **Download idêntico confirma também o sidecar que descreve o endereço final.** Com `deduplicate_by_sha256=True`, quando o conteúdo baixado é igual ao da versão guardada, só o sidecar dessa versão ganhava o `verified_at`. Se a fonte renomeou o arquivo e o nome antigo agora redireciona para o novo, esse sidecar guarda o endereço de antes: quem planeja a coleta seguinte procura a confirmação pelo endereço final da resposta, não a achava e baixava os mesmos bytes a cada rodada. Agora, quando o sidecar da versão guardada não descreve o endereço final (nem em `url` nem em `source_meta.requested_url`), o sidecar irmão mais recente que o descreve (mesma chave lógica, mesma extensão e mesmo `sha256`) ganha o `verified_at` também. É só um irmão, e só com o conteúdo que acabou de ser baixado: sidecar de outro conteúdo nunca é carimbado. Se o sidecar da versão guardada já descreve o endereço, nada a mais é gravado; se nenhum irmão o descreve, o caso fica numa linha de log (`INFO`). Falha ao gravar o irmão nunca derruba o download.

## [0.37.0] - 2026-12-18

### Adicionado

- **Download idêntico ao vigente registra `verified_at` no sidecar.** Com `deduplicate_by_sha256=True`, quando o conteúdo baixado é igual ao de uma versão já guardada, nenhuma versão nova é criada (como antes) e o sidecar da versão mantida passa a ganhar a chave `verified_at` (ISO 8601 UTC): a hora em que um download confirmou que aquele conteúdo ainda é o da fonte. `fetched_at`, `sha256`, `size_bytes` e `source_meta` não mudam; o sidecar conserva o mtime e as permissões e a chave só avança no tempo (um valor gravado mais de um dia à frente do relógio é tratado como inválido e sobrescrito). Sem isso, quem planeja a coleta seguinte não distinguia "conferido agora" de "sem conferir há semanas" e baixava os mesmos bytes de novo. Falha ao gravar a chave nunca derruba o download. Novas `quantilica.core.manifests.mark_sidecar_verified`, `read_sidecar_verified_at` e `VERIFIED_AT_KEY`.

## [0.36.0] - 2026-12-18

### Adicionado

- `quantilica.core.docs` reconhece o tipo `time` (hora do dia) do contrato de colunas: a coluna `Tipo` da tabela `Variáveis` é `hora`, compatível com `time32`/`time64` do esquema de referência.
- **Tabela `Variáveis` derivada do contrato de colunas** (`quantilica.core.docs`). `ler_contratos(pacote_ou_dir)` lê os `<dataset_id>.columns.toml` de uma pasta ou da subpasta `contratos/` de um pacote (`contratos_do_repositorio(repo)` procura em `src/*/contratos/`), só com `tomllib` e só nos campos da documentação (`nome`, `nome_na_fonte`, `tipo`, `descricao`, `unidade`, `formato`). `gerar_tabela_variaveis(contrato, schema_json)` produz a tabela com o tipo em português (`texto`, `inteiro`, `decimal`, `número`, `data`, `data e hora`, `lógico`), `nome_na_fonte` separados por ` / ` e o período de cada coluna lido do `<dataset_id>.schema.json`. `atualizar_variaveis(pagina_md, tabela)` troca a tabela sob `## Variáveis` e preserva o resto da página, inclusive o texto livre antes e depois dela; sem a seção, levanta `DocFormatError`.
- **`check_fetcher_docs`/`assert_fetcher_docs` conferem o contrato**, quando há um para o dataset (argumento novo `contratos`; sem ele, procura em `src/*/contratos/` ao lado de `docs/`; `{}` desliga). Viram erro: colunas do contrato diferentes das do `schema.json` (ignoradas as reservadas `_origem`, `geom_*`, `bbox_*` e as partições, que o dicionário também não precisa trazer); coluna `Tipo` do dicionário incompatível com o tipo Arrow do esquema (`string` é `texto`, `int*` é `inteiro`, `float`/`double` é `número` ou `decimal`, `decimal128` é `decimal`, `date32` é `data`, `timestamp` é `data e hora`, `bool` é `lógico`); coluna do contrato sem `descricao`; contrato ilegível ou sem página. Dataset sem contrato segue com as verificações de antes, sem mudança.
- `quantilica.core.lake.DatasetDescriptor` ganha o campo opcional `schema_version` (`int | None`, padrão `None`): a versão da norma de colunas dos Parquets do dataset. Vai para o `_dataset.json` só quando preenchido; descritores antigos, sem o campo, continuam válidos e voltam com `schema_version=None`, e chaves desconhecidas continuam ignoradas.
- Constantes `quantilica.core.lake.SCHEMA_VERSION = 2` (Parquet tipado, com nomes conformados) e `META_SCHEMA_VERSION = "quantilica.schema_version"` (chave do rodapé do Parquet). A chave é opcional: arquivos escritos antes da norma não a trazem.

## [0.35.0] - 2026-12-15

### Adicionado

- `quantilica.core.lake_profile.period_from_path` e `profile_from_lake` entendem mais dois formatos de partição de período, para os datasets do lake que não usam só `ano=`/`mes=1..12`:
  - `periodo=AAAA` (quatro dígitos) vale exatamente como `ano=AAAA`, quando o caminho não tem `ano=` nem `competencia=` (com um dos dois vale ele).
  - `mes=0` é o marcador de arquivo anual: `ano=2019/mes=0` vale `ano=2019`. Num dataset que tem `mes=0` em algum ano (anual até certo ponto, mensal depois), o perfil é `"anual"` e os anos com `mes=1..12` entram com as linhas e os nulos dos meses somados no ano, sem erro de granularidade mista. O formato e a versão do documento de perfil não mudam.
- `quantilica.core.docs.schema_from_lake` segue as mesmas regras: `periodo=AAAA` conta como ano e, com `mes=0` no dataset, `periodo_inicio`/`periodo_fim` das colunas ficam todos em ano.

### Alterado

- `period_from_path` levanta `ValueError` ("partição periodo='ate-2017' não é um ano AAAA") para `periodo=<valor que não é ano de quatro dígitos>` num caminho sem `ano=` nem `competencia=`, por exemplo o balde acumulado `periodo=ate-2017`: ele não é mapeado para um ano, que mentiria sobre a cobertura. Antes esse caminho dava `None`. Em consequência, `profile_from_lake` de um dataset com um `periodo=` assim levanta esse `ValueError` (e não `DatasetSemPeriodoError`, que só vale quando nenhum arquivo tem período) e o dataset fica sem perfil. Datasets só com `periodo=AAAA` passam a ter perfil em vez de `DatasetSemPeriodoError`.
- `profile_from_lake` levanta `ValueError` ("sobreposição") quando o mesmo ano tem arquivo `mes=0` e também `mes=1..12` (ou `ano=AAAA/` sem `mes`): somar os dois contaria as linhas duas vezes. Um arquivo agrupado em `ano=AAAA/` com `mes` nos membros ao lado de `mes=0` segue sendo granularidade mista (erro).
- `schema_from_lake`: se algum arquivo do dataset tem período inválido (por exemplo `periodo=ate-2017`), `periodo_inicio`/`periodo_fim` saem do dataset inteiro, coerente com o perfil (antes afirmava a cobertura só dos arquivos válidos).

### Corrigido

- `quantilica docs check` e `assert_fetcher_docs`: o nome de coluna com pipe (`Fração de Destilados|Lev|Cort`) já pode constar no dicionário de variáveis. A tabela Markdown exige `\|` dentro da célula, e a leitura devolvia o nome com a barra invertida (`Fração de Destilados\|Lev\|Cort`), que nunca batia com a coluna do esquema; agora o `\|` volta a ser `|`.

## [0.34.1] - 2026-12-14

### Corrigido

- `HostPolicy.max_redirects` passa a valer no `HttpClient` síncrono: o limite configurado agora é o que o cliente aplica. O campo existia, mas o `httpx2` seguia com o limite próprio de 20 redirecionamentos e a mensagem de `TooManyRedirects` citava um limite que ninguém aplicava. `request()`, `stream()` e o GET de reserva de `head_or_get()` seguem no máximo `max_redirects` redirecionamentos do host da URL pedida (um a mais levanta `TooManyRedirects` em `request()`; `stream()` deixa passar o `httpx2.TooManyRedirects`). O padrão do campo é 20, o mesmo limite de antes: quem não ajusta `max_redirects` não vê diferença, e o host sem política também fica com 20. O cliente persistente (`with HttpClient(...)`) abre um cliente irmão por limite diferente, que usa o mesmo pote de cookies do persistente (um cookie gravado por um host com política, inclusive num salto de redirecionamento, vale para os hosts sem política e vice-versa) e é fechado junto. O `AsyncHttpClient` não lê políticas de host e não muda.
- `quantilica.core.odata.iter_odata_key_pages`: `$orderby` e `$select` saem com a vírgula sem espaço (`Data,n`, e não `Data, n`). A gramática do OData não admite espaço depois da vírgula, e o Olinda do BCB responde 400 (`The URI is malformed`) à forma antiga; quem montava a consulta à mão para contornar pode deixar de fazê-lo. Os servidores que aceitavam os dois formatos seguem aceitando.

## [0.34.0] - 2026-12-12

### Adicionado

- `HttpClient.download_with_manifest` e `AsyncHttpClient.download_with_manifest` ganham `expected_size` (opcional, `None` por padrão): o tamanho que o chamador conhece do recurso, por exemplo o `size` de um catálogo, para servidores que respondem em partes (`Transfer-Encoding: chunked`) sem `Content-Length`. Só vale quando a própria resposta não diz o tamanho (sem `Content-Length`, sem total no `Content-Range` e sem `ETag` no formato `"<mtime>-<tamanho>"`; um corpo comprimido também não diz): a precedência é `Content-Length`, `Content-Range`, `ETag` com tamanho, e só então o `expected_size`. Nesse caso: (1) um download que termina com menos bytes que `expected_size` é tentado de novo (ver "Retomada" abaixo) e, esgotadas as tentativas, levanta `IncompleteDownloadError` (com `source`, o recebido e o esperado), sem promover o arquivo nem gravar o manifesto; (2) o frescor confere o tamanho: um arquivo local, ou um sidecar com `size_bytes`, menor que `expected_size` não é fresco e o recurso é baixado de novo. Mais bytes que o `expected_size` são aceitos nos dois casos, porque o catálogo pode estar velho e tratá-lo como verdade rebaixaria os mesmos bytes a cada rodada. Consequência: um `size` errado no catálogo, **maior** que o arquivo real, é erro a cada rodada até o catálogo ser corrigido; o custo por recurso é de no máximo `attempts` corpos inteiros (`attempts` + 1 se a fonte manda `ETag` forte ou `Last-Modified` e ignora `Range`). Sem `expected_size` nada muda.
- `IncompleteDownloadError.source` (`"content-range"`, `"etag"` ou `"catalog"`).
- `is_remote_more_recent(..., expected_size=...)` e `manifest_matches_remote(..., expected_size=...)` aceitam o mesmo tamanho. Nova `quantilica.core.manifests.etag_implied_size`: o tamanho que um `ETag` `"<mtime>-<tamanho>"` carrega (`None` se o formato é outro).

### Alterado

- **Retomada de download interrompido** (`download_with_manifest`, sync e async): toda retomada por `Range` passa a levar `If-Range`, com o `ETag` forte (ou, sem ele, o `Last-Modified`) da resposta que começou o arquivo parcial, e uma resposta 206 cujo `ETag`/`Last-Modified` difere dos do início é descartada e a transferência recomeça do zero. Sem `ETag` forte nem `Last-Modified` nada prova que os bytes seguintes são do mesmo arquivo, então a transferência recomeça do zero em vez de retomar (antes retomava com `Range` puro). Isso vale para erro de rede e para tamanho incompleto, e evita um arquivo com o começo de uma versão e o fim de outra. Além disso, a resposta 206 só é aceita se o `Content-Range` existe, é válido e começa exatamente no byte já gravado e, quando o total é conhecido pelo início do arquivo (`Content-Length` ou `ETag` com tamanho), se o total declarado é o mesmo; caso contrário o parcial é descartado e a transferência recomeça do zero (conta como tentativa), em vez de concatenar bytes de outro trecho ou de outra versão. Um 206 sem `Content-Range` também recomeça. Se o 206 não repete o `ETag`/`Last-Modified`, o manifesto guarda os da resposta que começou o arquivo (antes saíam vazios, e a rodada seguinte ficava sem validador). Limite conhecido: um servidor que ignora `If-Range` e responde 206 sem mudar `ETag`/`Last-Modified` (ou sem mandá-los) ainda pode colar duas versões.
- O `ETag` só conta como portador de tamanho quando é `"<mtime>-<tamanho>"` com o mtime **fracionário** (`"1793725707.93-55520058"`). Os `ETag` hexadecimais (Apache `"<tamanho>-<mtime>"`, nginx `"<mtime>-<tamanho>"`) deixam de ser lidos como tamanho: o Apache era lido com o mtime no lugar do tamanho, e o sidecar do bruto nunca casava.

### Corrigido

- Frescor de servidor chunked sem `Content-Length`: um arquivo local cortado (menor que o tamanho do `ETag` `"<mtime>-<tamanho>"` do HEAD) era tido como em dia quando a fonte não manda `Last-Modified`, e o recurso nunca era baixado de novo. Agora um arquivo local menor que o tamanho do `ETag` é rebaixado. Um `ETag` com tamanho menor que o local é ignorado, como já era no download (o `ETag` pode estar velho). O `Content-Range` de um HEAD não esconde mais o `ETag`.
- Só sidecar (bruto removido): um sidecar de download que ficou menor que o tamanho do próprio `ETag` gravado deixa de casar com o `ETag` remoto igual e é rebaixado.
- Download cujo tamanho "confere" só porque o `ETag` ou o `expected_size` era menor que o recebido deixa de dispensar a guarda da quebra de linha final: um CSV cortado no meio da linha não vira bruto por causa de um tamanho velho. Efeito colateral aceito: um CSV legítimo sem `\n` final, servido sem `Content-Length` com um `ETag` de tamanho **menor** que o corpo, passa a ser recusado (antes era aceito).
- Uma retomada que recebe 416 (o arquivo no servidor é menor que o parcial) recomeça do zero sem trocar o erro final `IncompleteDownloadError` (recebido x esperado) por um `RetryError` de 416.

## [0.33.1] - 2026-12-11

### Corrigido

- **Pisos de `pyarrow` e `pyyaml` por versão do Python.** O piso `pyarrow>=15.0.0` não tem roda para o Python 3.13 (a primeira é a 18.0.0; para o 3.14, a 22.0.0), e `pyyaml>=6.0` não tem roda para o 3.12 (6.0.1; 6.0.2 para o 3.13 e 6.0.3 para o 3.14): em instalação no piso o `uv` tentava compilar e falhava. O extra `docs` e o grupo `dev` passam a declarar o piso de cada Python com marcadores de ambiente. A suíte (1080 testes) passa nos pisos em 3.12, 3.13 e 3.14.

## [0.33.0] - 2026-12-11

### Adicionado

- `quantilica.core.storage.ConventionalDataRepository` (também exportada em `quantilica.core`): repositório do bruto que implementa a convenção de nomes. `path_for_entry` usa o `group` da entrada como pasta e como prefixo do arquivo, `<pasta>_<token de partição>[_<slug>]@<carimbo>.<ext>`, com o token de `format_partition_token` (`2026-T3`, `2026-03`, `2026-03-15`, geografia em minúsculas ao final), sem subpasta por ano; o id da entrada (`identifiers.entry_id`) é o nome sem carimbo e sem extensão. Entrada sem `group` levanta `StorageError`. A classe é adicional: `BaseDataRepository` não muda.

## [0.32.0] - 2026-12-11

### Adicionado

- `lake.SKIP_REASONS` e `lake.Planned` ganham o motivo `vazio`: arquivo bruto sem nenhuma linha de dados (só preâmbulo e cabeçalho, ou só uma linha avisando que não há dados), que não gera Parquet porque não há o que converter. Os motivos aceitos passam a ser `gemeo`, `nao_tabular`, `superado` e `vazio`.

### Corrigido

- A docstring de `format_partition_token` não atribui mais o token `AAAA-T1` à ISO 8601: o trimestre é convenção do projeto (a ISO 8601-2 usa `AAAA-33`..`AAAA-36`; a RFC 3339 não define trimestre). O comportamento não muda.

## [0.31.0] - 2026-12-09

### Adicionado

- `quantilica.core.renames`: protocolo de renomeação do bruto. `ENTRY_POINT_GROUP` (`quantilica.renomeacoes`), `Renomeacao(caminho, dataset_id=None)` e `load_rule(fetcher_id)` (regra instalada pelos pontos de entrada; `None` se não há); `resolve(regra, caminho)` normaliza com `ledger.normalize_path`, devolve `None` para caminho igual, recusa `_versoes/` e mudança de fonte e preenche o `dataset_id` com o segundo segmento; `rewrite_manifest` (pura: sufixo de `path`, `dataset_id` e `metadata.renomeacoes`, mesma semântica do ledger) e `has_rename` (a operação já está no histórico: a retomada não duplica a entrada) e `rewrite_sidecar` (grava o `<arquivo>.manifest.json` de forma atômica, depois do dado, mantendo o sidecar mais novo que ele).
- `quantilica.core.identifiers`: gramática do identificador de dataset, em funções puras. `check_dataset_id` confere o id (kebab em minúsculas, sem ano, sem repetir o id da fonte, até 40 caracteres, ou 64 para `<coleção>-<tabela>`, e o prefixo da coleção); `derive_alias` (nome da view: `-` vira `_`); `entry_id` (nome do arquivo bruto sem carimbo nem extensão, coerente com `file_key` e `build_stamped_filename`); `check_lake_linkage` (todo dataset do lake liga-se a uma pasta do bruto por igualdade, coleção ou partes, e toda pasta do bruto a um dataset, exceto as que começam por `_`); `check_declared_outputs` (dataset gravado e não declarado, e o inverso). Cada achado é um `IdProblem` com `warning` por padrão e `error` com `strict=True`.
- `quantilica.core.docs`: o estado `catalogado` (conhecido e não coletado: a página pode existir sem o id estar em `datasets` e não tem esquema), o campo opcional `dataset.colecao` no cabeçalho e o campo `lake.falta`, que o estado `parcial` passa a exigir.
- `check_fetcher_docs` e `assert_fetcher_docs` ganham o parâmetro `strict` (só por nome, padrão `False`). Regras novas, todas avisos por padrão e erros com `strict=True`: o id de cada página e de cada dataset declarado passa por `check_dataset_id` (com `colecao` do cabeçalho); `parcial` sem `lake.falta`; `parcial` recebe as verificações de `convertido` (esquema, partições, dicionário); `catalogado` com `.schema.json` ou declarado pelo conversor; `.schema.json` sem página correspondente.

### Alterado

- `check_fetcher_docs`: uma página `catalogado` ou `so-bruto` fora de `datasets` deixa de ser erro ("página sem dataset correspondente"): o conversor declara só o que grava no lake, e nenhum dos dois estados vai ao lake. Um dataset declarado cuja página é `so-bruto`, ou uma página `so-bruto` com `.schema.json`, vira aviso (erro com `strict=True`). As demais páginas sem dataset continuam erro.

### Corrigido

- `quantilica.core.renames.rewrite_manifest`: alinhado ao portal. O sufixo de `path` só troca numa fronteira de segmento (`/x/xb3/a/f.csv` não casa com `b3/a/f.csv`). `metadata` que não é objeto, ou `metadata.renomeacoes` que não é lista, deixam de ser sobrescritos: o histórico não é acrescentado e o aviso sai pelo novo parâmetro opcional `warnings: list[str] | None` (também em `rewrite_sidecar`).
- `FtpClient.download_with_manifest`: uma data que existe nunca sai com a procedência `coleta`. Com `remote_modified` (listagem do chamador) e `modified_source="coleta"`, vale `list`; com `source_modified` e `modified_source="coleta"`, a data é gravada sem rótulo (o cliente não tem como adivinhar a origem).
- `enrich_sidecar_source_meta`: a procedência `coleta` ("não há data") passa a ceder quando o enriquecimento preenche um `last_modified` que estava ausente; o rótulo que chega substitui `coleta`, em vez de a data entrar e o rótulo continuar `coleta`. Um `coleta` sem data chegando, e um rótulo `coleta` que chega, não mudam nada.

## [0.30.0] - 2026-12-07

### Adicionado

- `Cadencia` e `CADENCIAS` em `quantilica.core.registry` passam a aceitar `"weekdays"` para coletores com atualização apenas em dias úteis.

## [0.29.0] - 2026-12-06

### Adicionado

- `quantilica.core.ledger`: regras puras (sem banco e sem I/O) de um registro de versões de arquivos brutos, para que quem grava e quem lê o registro escolham a mesma versão vigente:
  - `normalize_path` e `normalize_sha256`: caminho relativo do ledger (`/`, sem `..`, raiz ou unidade) e SHA-256 em minúsculas;
  - `select_current(versions, exclusions, *, self_selecting, order)`: a versão vigente de cada arquivo, devolvida em `Selection(current, excluded)`. Ordena da mais nova para a mais antiga por `observed_at` (hora do evento no cliente), com `created_at` na falta dela (ou só por `created_at`, com `order="created_at"`), e desempata pelo `id`. As exclusões `use_previous` e por caminho valem antes da escolha; a comum, depois; as fontes de seleção própria (`SELF_SELECTING_SOURCES`) mantêm todos os caminhos;
  - `Exclusions.build(...)`, `ShaExclusion`, `PathExclusion` e `applied_path_exclusions` para as duas tabelas de exclusão;
  - `plan_signature` e `pairs_signature`: a assinatura do plano (SHA-256 da lista ordenada `caminho<TAB>sha256`), estável entre implementações;
  - `source_plan`, `plan_by_source` e `plan_across_sources`: assinatura, contagem, bytes, versões sem tamanho e exclusões de cada fonte. `plan_across_sources` faz a escolha conjunta de todas as fontes, em que um caminho presente em duas fontes fica com a da versão mais nova.
- `SourceMetadata` ganha campos opcionais (todos `None` por padrão; sidecars antigos continuam carregando): `content_type`, `content_length` (inteiro, como o servidor informou: `Content-Length` ou `SIZE`), `requested_url` (a URL pedida; `DownloadManifest.url` segue sendo a final, depois dos redirecionamentos), `server_date` (cabeçalho HTTP `Date`) e `modified_source`, a procedência de `last_modified`. O enum `ModifiedSource` lista os valores (`header`, `mdtm`, `list`, `api`, `catalogo`, `nome`, `coleta`); o campo é texto livre, então um valor novo de outro escritor é lido sem perda. Com `last_modified` vazio, `modified_source` diz por que não há data (por exemplo `coleta`: o servidor não informa nada).
- `SourceMetadata.last_modified_at`: `last_modified` como `datetime` UTC (aceita ISO 8601 e HTTP-date).
- `enrich_sidecar_source_meta(target, source_meta)` e `read_sidecar_source_meta(target)`: completam o `source_meta` de um sidecar existente editando o JSON cru (nenhuma outra chave muda), de forma atômica (arquivo temporário e renomeação) e só quando algo muda. Só preenchem campo ausente; valor já gravado nunca é sobrescrito.
- `HttpClient.download_with_manifest` e `AsyncHttpClient.download_with_manifest` ganham `source_modified` e `modified_source`: uma data de origem que o chamador já conhece (catálogo, API), usada só quando o servidor não manda `Last-Modified` (**o cabeçalho do servidor vence**). `modified_source` pode vir sem data, para registrar por que não há (`"coleta"`).
- `FtpClient.download_with_manifest` ganha os mesmos `source_modified` e `modified_source`. A data gravada segue a precedência `MDTM` do servidor, depois `source_modified`, depois `remote_modified` (a da listagem, `"list"`), depois o `LIST` do próprio arquivo. `remote_size` e `remote_modified` agora também são gravados no `source_meta`, não só usados na comparação.
- FTP: quando o `MDTM` falha e o chamador não trouxe data, o cliente pergunta o `LIST` do arquivo (data e tamanho) e grava `modified_source="list"`. A data do `LIST` não tem fuso nem segundos e é gravada como se fosse UTC; a procedência `list` avisa da precisão menor.

### Alterado

- `source_meta` passa a ser gravado sempre que **algum** campo é conhecido (antes, só com `ETag` ou `Last-Modified`). O HTTP grava `content_type`, `content_length` (o tamanho total, também após retomada por `Range`), `server_date` e `requested_url`.
- `source_meta.last_modified` é gravado em ISO 8601 UTC (`2026-12-06T09:30:00Z`) tanto no HTTP (antes, o cabeçalho cru em HTTP-date) quanto no FTP (antes `+00:00`). A leitura aceita as duas formas, e `DownloadManifest.read_json` devolve a string como está no arquivo.
- `DownloadManifest.read_json` restaura todos os campos de `SourceMetadata` (antes perdia `published_at` e `expected_cadence`).
- HTTP: quando o arquivo já está atualizado, ou quando o download repete um conteúdo já guardado (`deduplicate_by_sha256`), o `source_meta` do sidecar existente é completado com o que o servidor informou. `sha256`, `size_bytes` e o resto do manifesto não mudam; sem sidecar, nada é criado. Se o servidor não manda `Last-Modified` e o arquivo está presente, a versão guardada pode ser mais antiga que a que o servidor descreve; nesse caso só entram `content_type`, `server_date`, `requested_url` e `content_length` (se igual ao `size_bytes`), nunca `etag`, `last_modified` nem a data informada pelo chamador. Uma falha ao gravar o sidecar vira aviso no log.
- O enriquecimento do sidecar preserva o `mtime` e as permissões que ele tinha (`trusted_sha256` e quem compara "arquivo mais novo que o sidecar" continuam valendo), e uma data já gravada sem procedência nunca é rotulada por uma fonte de menor precisão (`list`).
- FTP, ramos "arquivo existente e atual" e "só sidecar atual": completam o sidecar com `MDTM` (`modified_source="mdtm"`) e `SIZE` (um `SIZE` extra só se o sidecar ainda não tem `content_length`), atomicamente.
- FTP, retenção só do sidecar: a data gravada só é comparada por igualdade com o `MDTM` quando vem do próprio `MDTM` (`modified_source` `mdtm` ou ausente); data de catálogo, de `LIST` ou do chamador usa a regra do `fetched_at` (antes, nunca igualava e o arquivo era rebaixado a cada execução).
- FTP: o `LIST` de reserva roda depois do `RETR`, em conexão à parte, e o `SIZE` do enriquecimento só é pedido uma vez por sidecar (nunca com `remote_size` do chamador; um servidor que recusa `SIZE` não paga `TYPE I` + `SIZE` a cada execução). Um erro no enriquecimento nunca vira rebaixa.
- FTP: o `SIZE` do download passa a ser precedido de `TYPE I` (muitos servidores recusam `SIZE` em ASCII, e o `content_length` e o total do progresso ficavam vazios).

### Limitações conhecidas

- O enriquecimento lê e regrava o sidecar sem trava: se outro processo regrava o mesmo sidecar entre a leitura e a renomeação, a atualização mais lenta vence (perda de uma atualização). O efeito é só a ausência de campos descritivos, que a próxima passagem completa.
- Cada enriquecimento é uma gravação atômica com `fsync` do sidecar; numa varredura de muitos arquivos que ainda não têm os campos, a primeira passagem concentra essas gravações (as seguintes não gravam nada, pois não há o que completar).

### Corrigido

- FTP: o `MDTM` (UTC, RFC 3659) era convertido com `time.mktime`, isto é, lido como hora local: o `mtime` do arquivo baixado e a comparação de frescor erravam pelo fuso da máquina. Passa a usar o datetime UTC (`timestamp()`). Arquivos baixados antes, em máquina com fuso a leste de UTC, têm o `mtime` atrasado do fuso e são baixados uma vez de novo; a oeste, o `mtime` adiantado fazia o arquivo parecer em dia por algumas horas a mais.

## [0.28.2] - 2026-12-02

### Corrigido

- `select_current`: a variável de tipo passa de restrita (`str` ou `PurePath`) a limitada (`str | PurePath`), e o verificador de tipos passa a devolver `list[Path]` para entrada `Path` (antes devolvia `list[PurePath]`). Só tipagem; o comportamento em execução não muda.

## [0.28.1] - 2026-11-30

### Corrigido

- `check_payload`: um ZIP com membro em método de compressão que o Python não lê (Deflate64, usado em CSVs muito grandes, como os microdados do ENEM 2025) deixa de derrubar a validação com `NotImplementedError` e de ter o download descartado. O arquivo passa a ser testado inteiro pelo 7-Zip (`7z`, `7zz` ou `7za`) e uma falha vira `CorruptPayloadError`; sem 7-Zip, valida o índice do ZIP e o CRC dos membros legíveis e registra um aviso no log com os membros que ficaram sem conferência até a extração. `NotImplementedError` no `testzip` também vira `CorruptPayloadError` ("ZIP inválido").

## [0.28.0] - 2026-11-28

### Adicionado

- `FtpClient.download_with_manifest` ganha a retenção só do sidecar, no mesmo modo do cliente HTTP: com o arquivo ausente e o `<arquivo>.manifest.json` presente e legível, compara o que o servidor oferece com o manifesto e, se bater, dá o arquivo por em dia sem baixar nem recriá-lo. Uma conexão por sondagem (`TYPE I`, `SIZE`, `MDTM`). Critérios, todos conservadores (na dúvida, baixa):
  - tamanho: o `SIZE` remoto tem de existir e ser igual ao `size_bytes` do manifesto;
  - data: o `MDTM` (UTC) tem de existir; se o manifesto o guarda (`source_meta.last_modified`, gravado pelo próprio FTP) a data tem de ser **igual** (qualquer diferença baixa, inclusive a mais velha); nos manifestos antigos, que só têm `fetched_at`, o `MDTM` tem de ser não mais novo que `fetched_at` menos 1 dia (`FETCHED_AT_MARGIN`, folga para servidor cujo `MDTM` vem em hora local; custo: rebaixar uma vez os arquivos alterados no último dia antes do download);
  - manifesto ausente, ilegível ou que não seja um objeto JSON, servidor sem `SIZE` ou `MDTM`, resposta malformada ou erro de conexão baixam. `force=True` baixa sempre; com o arquivo presente nada muda (compara o `mtime` local com o `MDTM`).
- `FtpClient.download_with_manifest(..., remote_size=None, remote_modified=None)`: quem já tem tamanho e data da listagem os passa e a comparação com o manifesto não abre conexão de sondagem; o que faltar conta como desconhecido (baixa). `remote_modified` deve estar em UTC (datetime aware; naive é tomado como UTC): o `LIST` de servidores IIS vem em hora local e precisa ser convertido antes.
- `FtpClient.download_with_manifest` grava o `MDTM` remoto em `source_meta.last_modified` (ISO 8601, UTC) do manifesto e passa a lê-lo antes do `RETR`: se o arquivo mudar no meio da transferência, o manifesto fica com a data velha (rebaixa na próxima), nunca a data nova com o conteúdo velho.
- `quantilica.core.manifests.manifest_matches_remote(manifest, *, remote_size, remote_modified, remote_etag=None, check_size=True)` e `parse_remote_datetime(value)`: a regra de frescor do HTTP na retenção só do sidecar, extraída para funções reutilizáveis (o comportamento do cliente HTTP não muda). O FTP usa `parse_remote_datetime` e uma regra própria, mais estrita, porque o `MDTM` é a única prova de versão (sem `ETag`).
- `parse_ftp_list_line(line, *, now=None)`: relógio injetável para resolver o ano das linhas `ls -l` que trazem hora em vez de ano. Sem `now` o comportamento é o de antes (relógio local).

### Corrigido

- `parse_ftp_list_line`: o instante resolvido de uma linha `ls -l` com hora deixa de herdar os segundos e microssegundos do relógio (agora é `HH:MM:00`), e `Feb 29` num ano não bissexto deixa de levantar `ValueError` (recua para o ano bissexto mais recente em que a data existe).
- `tests/test_ftp.py`: os testes de "hora recente" não dependem mais do relógio real. Antes `test_parse_ftp_list_line_unix_regular_file_recent_time` falhava de 01/01 a 21/04 de cada ano; agora os dois lados da virada usam relógio fixo.

### Alterado

- README: instalação só por `uv add`, tabela de módulos conferida contra o pacote (a linha `metadata` descrevia um módulo que não existe; entram `ftp`, `ratelimit`, `ckan`, `odata`, `files`, `sync`, `regeneration`, `lake`, `registry`, `dates`, `config` e `cache`) e o exemplo de uso grava o sidecar com `write_manifest_sidecar` (o `stat.path.with_suffix(...)` falhava: `ObjectStat.path` é `str`).
- `lake_root()` deixa de usar `~/data/lake` como padrão e passa a usar `<default_data_dir()>/lake`. Novo `default_data_dir()`: `$XDG_DATA_HOME/quantilica` ou, sem ela, `~/.local/share/quantilica`. `QUANTILICA_LAKE_DIR` e `QUANTILICA_DATA_DIR` continuam tendo precedência; quem já as define não muda de caminho.

## [0.27.1] - 2026-11-19

### Corrigido

- `decompress_archive` e `extracted_archive` deixam de gravar os membros-lixo no destino: temporários do Office (`~$*`), checksums `md5_*`, `Thumbs.db`, `.DS_Store` e entradas sob `__MACOSX/` (nomes comparados sem diferenciar maiúsculas). Antes só deixavam de ser escolhidos como resultado, mas continuavam na pasta de extração, e quem lista a pasta (`rglob`, `glob("*")`) os lia como dados. ZIP e TAR não os extraem (o ZIP continua checando todos os membros contra path traversal); no `.7z`/`.rar` o `7z` escreve tudo, então os arquivos-lixo que a própria extração criou são removidos em seguida (lixo que já estava em `output_dir` fica, pois é do chamador). Arquivo só com lixo extrai nada e devolve o destino (ou levanta `StorageError` se `target_extensions` foi pedido); arquivo vazio continua levantando `Archive produced no files`.

## [0.27.0] - 2026-11-19
### Alterado
- `profile_from_lake`: um Parquet agrupado em `ano=AAAA/` (sem `mes=` no caminho) cujos membros do rodapé `quantilica.members` têm todos a coluna de membro `mes` passa a ter perfil `mensal`, com períodos `AAAA-MM`, em vez de um período anual que somava os retratos de todos os meses. Tudo é exato e vem só do rodapé: `linhas` do mês é a soma de `rows` dos membros dele; os nulos de cada coluna são a soma de `null_counts[coluna]` dos membros do mês que a trazem (estatística gravada por `LakeWriter.write_group(member_stats=True)`, do `quantilica-analytics`), mais as `rows` dos membros do mês que não a trazem; coluna que nenhum membro do mês traz fica `None` naquele mês (a coluna não existia ali), de modo que `derivar_eras` enxerga as colunas que entram no meio do ano. Meses com soma de `rows` 0 são descartados. `null_counts` de membro maior que as `rows` dele, ou citando coluna que não existe no esquema do arquivo, levanta `ValueError` (nada é aparado em silêncio). `LakeProfile.colunas` sai na ordem do esquema do arquivo. Membro sem `null_counts` nesse caminho levanta `ValueError` (regrave o arquivo com a estatística); não há aproximação. O formato do documento do perfil não muda (`versao` continua 1, sem chave nova). Membros sem `mes`, ou arquivo sem membros, continuam `anual`; `mes` só em parte dos membros, fora de 1-12 ou `rows` que não somam o `num_rows` do arquivo levantam `ValueError`; misturar esse tipo de arquivo com `ano=/mes=` ou com arquivos anuais é granularidade mista (`ValueError`).

## [0.26.0] - 2026-11-18
### Adicionado
- `trusted_sha256(path)` (em `quantilica.core.manifests`, exportada de `quantilica.core`): devolve o sha256 gravado no sidecar `<arquivo>.manifest.json` sem ler o arquivo, quando o sidecar é confiável (JSON válido, `sha256` de 64 hex, `size_bytes` igual ao tamanho atual e arquivo não mais novo que o sidecar, com tolerância de 2 s); caso contrário calcula lendo o arquivo (`sha256_file`). O sidecar é procurado ao lado do caminho informado, e não do alvo de um link simbólico (o tamanho e o `mtime` são os do alvo). `QUANTILICA_LAKE_REHASH=1` força sempre a leitura. Evita baixar o bruto inteiro a cada build quando ele está numa montagem de rede. **Limite da garantia:** na prática o que protege é o tamanho. O `mtime` do bruto baixado costuma ser o `Last-Modified` do servidor, quase sempre mais velho que o sidecar, então a regra do `mtime` só pega arquivo regravado depois do sidecar na mesma máquina; um arquivo trocado por outro conteúdo do mesmo tamanho não é percebido. Para detectar isso, use `QUANTILICA_LAKE_REHASH=1` ou uma auditoria que leia os arquivos.

### Corrigido
- `check_fetcher_docs`/`parse_variables_table`: nome de coluna com espaço nas pontas (o nome real da coluna no Parquet, como em alguns datasets de anac, inep, anp e datasus) passa a ser comparado exato. Na tabela de variáveis o nome vai entre crases e o texto entre elas vale literalmente (`` ` NOME ` `` é `" NOME "`); os espaços de fora das crases continuam sendo só o enchimento da tabela. Antes a célula era aparada e o check acusava divergência que não existia. Nome escrito na página que só difere do da coluna no esquema nos espaços das pontas (por exemplo, a página antiga que o escreve aparado) deixa de gerar erro e passa a gerar um **aviso** com o nome exato esperado.

### Alterado
- Verificação de tipos com `pyright` (`[tool.pyright]`, modo `basic`) zerada em `src`; `parse_ftp_list_line` devolve `None` para mês desconhecido em vez de `TypeError`.


## [0.25.0] - 2026-11-16
### Adicionado

- `HttpClient.share_host_state(outro)`: o cliente passa a usar as políticas por host, o limitador de intervalo mínimo, os guardas (pausa de `429`, disjuntor) e os semáforos de `max_concurrency` de `outro`. Serve aos clientes por thread de um download paralelo, que mantêm cada um o seu pool de conexões mas obedecem a um só ritmo por host (antes, N clientes mandavam N vezes o ritmo configurado).

### Corrigido

- `HostPolicy.max_concurrency` vale também em `HttpClient.stream()` (e, portanto, em `download_with_manifest`, `get_bytes` e no `GET` de `head_or_get`): a vaga fica presa até o fim do bloco `with`, é devolvida em qualquer saída (exceção, status de erro, gerenciador abandonado) e não trava uma chamada aninhada da mesma thread ao mesmo host. Antes só `request()` aplicava o teto. **Atenção:** o padrão `max_concurrency=4` passa a valer também nos downloads: quem tem política só com `min_interval` fica com no máximo 4 downloads simultâneos por host. O teto existe só no `HttpClient` síncrono (o `AsyncHttpClient` não tem). O corpo de um `stream()` não deve chamar outro host que tenha política (duas threads, cada uma com a vaga de um host, esperando a do outro, travam com `max_concurrency=1`); uma espera por vaga acima de 60 s (`HOST_SLOT_WARN_AFTER`) gera um aviso no log com o host e a thread, sem erro. Um `stream()` aberto e nunca fechado devolve a vaga quando o gerador é finalizado (na hora no CPython; em ciclo de referências, só quando o coletor roda).
- Com política por host, a vaga de `max_concurrency` passa a ser tomada **antes** da ficha do ritmo (em `request()` era depois): o intervalo mínimo é contado a partir do momento em que a requisição pode de fato sair, e requisições que esperavam a vaga já não saem em rajada. Sem política, nada muda.


## [0.24.0] - 2026-11-15
### Adicionado

- `lake_profile.period_from_path` e `profile_from_lake` aceitam cinco granularidades (`GRANULARIDADES`): `anual` (`AAAA`), `semestral` (`ano=` + `semestre=1-2`, `AAAA-S1`), `trimestral` (`ano=` + `trimestre=1-4`, `AAAA-T1`), `mensal` (`AAAA-MM`) e `diaria` (`ano=` + `mes=` + `dia=`, `AAAA-MM-DD`). Os valores das chaves são só dígitos ASCII (`+3`, `1_1`, espaços e dígitos não ASCII levantam `ValueError`). Valores fora da faixa, dia inexistente, `dia=` sem `mes=` e combinações ambíguas (`semestre=` com `trimestre=`, por exemplo) levantam `ValueError`; o dataset segue com uma granularidade só (mista é erro). `derivar_eras` não supõe granularidade. **Muda o resultado de alguns datasets** (os perfis são regerados no próximo `catalog sync`): pastas `ano=/mes=/dia=` (como o b3) passam de `mensal` a `diaria`; `ano=/trimestre=` (como o pgfn) passa de `anual` a `trimestral`; `ano=/dia=` sem `mes=`, `ano=/trimestre=/mes=` e `competencia=` junto com `semestre=`/`trimestre=`/`dia=` passam a levantar `ValueError` (o dataset fica sem perfil); e `schema_from_lake` passa a gravar `periodo_inicio`/`periodo_fim` desses datasets no formato da nova granularidade (`AAAA-T1`, `AAAA-MM-DD`). Datasets só com `ano=` ou `ano=/mes=` (ou `competencia=` sozinho) seguem iguais.
- `lake_profile.period_from_path` aceita `competencia=AAAAMM` (sem `ano=`) como período mensal (`AAAA-MM`); com `ano=` e `competencia=` no mesmo caminho vale o `ano=`. `profile_from_lake` passa a perfilar datasets particionados assim, com granularidade `mensal`.
- `lake_profile.DatasetSemPeriodoError` (subclasse de `ValueError`).

### Alterado

- `lake_profile.profile_from_lake`: as colunas que os rodapés declaram em `quantilica.member_columns` saem do perfil, além das de `EXCLUDED_COLUMNS` (`uf` deixa de ser a única).
- `lake_profile.profile_from_lake`: dataset em que nenhum arquivo tem `ano=` (nem `competencia=`) levanta um único `DatasetSemPeriodoError` com a contagem de arquivos, em vez de um `ValueError` pelo primeiro arquivo. Como é um `ValueError`, quem já o capturava segue funcionando. Dataset com só parte dos arquivos sem período levanta `ValueError` com a contagem.

## [0.23.0] - 2026-11-15

### Adicionado

- `HostPolicy` ganha token bucket, backoff de `429` por host e disjuntor.
  Sem configurar os campos novos o comportamento é o de antes:
  - `burst` (capacidade do balde; `1`, o padrão, é o espaçamento fixo de
    sempre).
  - `429`: por padrão (`backoff_base=None`) só a requisição recusada espera,
    pelo `Retry-After` do servidor (nunca cortado) ou, sem ele, pelo
    `retry_base_delay` do cliente dobrando a cada tentativa. É opt-in definir
    `backoff_base`: aí o host inteiro pausa (todas as threads, não só a
    recusada) por `Retry-After` quando houver, ou por `backoff_base` dobrando a
    cada `429` seguido (também com corpo HTML), e zera na primeira resposta
    boa. Respostas `429` da mesma rajada contam uma vez só: a que chega
    enquanto a pausa vigente corre devolve o tempo que falta, sem escalar. O
    backoff dobrado para em 300 s; só um `backoff_max` explícito também limita
    o `Retry-After` do servidor.
  - Disjuntor (opt-in, `breaker_threshold`/`breaker_cooldown`/
    `breaker_statuses`): um status de `breaker_statuses` (`405`) fora de `HEAD`
    ou uma página HTML de manutenção ou bloqueio abre o disjuntor; aberto, o
    host recusa na hora com `CircuitOpenError`, sem enviar nada nem tentar de
    novo; passado o cooldown uma requisição de teste decide, e qualquer
    resultado dela que não seja sucesso (5xx, `429`, erro de rede) reabre o
    disjuntor em vez de travá-lo. `HEAD` respondido com status do disjuntor ou
    `403` é neutro (não zera a contagem nem fecha o meio-aberto), e o `GET` de
    reserva do `head_or_get` passa pelo disjuntor.
  - Página HTML de manutenção (`looks_like_maintenance_html`): só vale corpo
    HTML curto (cabe nos 8 KiB lidos e tem pouco texto visível) com o marcador
    no texto visível (título conta; script, estilo, comentário e elemento
    oculto não) e resposta suspeita: status de erro (`>= 400`) ou HTML numa URL
    que não é de página (`.html`, `.php`, terminada em `/`...).
    `detect_maintenance_html=False` desliga a heurística e mantém o disjuntor
    por status (`405`). Só as chamadas que leem o corpo inteiro (`request`,
    `get`, `get_json`...) o inspecionam: `stream()` não inspeciona o corpo,
    só o status.
  Vale em `request`, `stream` e no `GET` de reserva do `head_or_get` do
  `HttpClient`; o `AsyncHttpClient` segue sem política de host. Novos:
  `quantilica.core.ratelimit` (`TokenBucket`, `CircuitBreaker`, `HostGuard`,
  `CircuitOpenError`, `looks_like_maintenance_html`) e `MaintenancePageError`.
- `quantilica.core.regeneration`: detector de regeração. `RegenerationRule`
  (colunas de carimbo a ignorar, delimitador, codificação, ordem opcional) e
  `normalized_content_sha256` hasheiam o conteúdo sem o carimbo, sem BOM, sem
  diferença de quebra de linha e dentro de gzip. `detect_regeneration` compara
  com o manifest anterior (`content_sha256` só vale com o mesmo `normalizer`) e
  devolve `skipped` quando só o carimbo ou o ETag mudou, `changed` quando o dado
  mudou ou não há hash comparável e `new` sem versão anterior.
  `with_content_hash` preenche `content_sha256` e `normalizer` no manifest.
  Campos além do cabeçalho entram no hash (marcados à parte, para nunca
  passarem por coluna comum), então uma linha com campo a mais não vira
  `skipped` por engano; o `GzipFile` e o arquivo sob ele são fechados.
- `quantilica.core.odata`: paginação OData por intervalo de chave, sem
  `$skip`. `iter_odata_key_pages`/`iter_odata_rows` pedem `chave gt última`
  ordenado pela chave com `$top` (`start`/`stop` inclusivos, `base_filter`,
  `select`, chave repetida com `unique_key=False` e `tiebreak`), terminam na
  página vazia (a página curta só encerra com `trust_short_page=True`, porque
  o servidor pode limitar o `$top`) e levantam `ODataPaginationError` quando a
  fonte ignora o `$filter` (caso do Ipeadata) ou manda chave nula em vez de
  repetir para sempre. O `base_filter` entra sempre entre parênteses. Chaves de
  texto são comparadas em Python e o servidor ordena pela própria colação: as
  duas ordens podem divergir (maiúsculas, acentos), então prefira chave
  numérica ou data ISO. `http_odata_fetcher` liga o helper ao `HttpClient` e
  levanta `ODataPaginationError` quando um `200` vem sem lista em `value_key`
  (lista vazia é página vazia válida), em vez de truncar em silêncio;
  `odata_literal` formata os literais.
- `quantilica.core.lake_profile` (extra `docs`, `pyarrow`): `profile_from_lake(lake_dir, source_id, dataset_id)` lê só os rodapés Parquet e devolve um `LakeProfile` com o documento `perfil` (versão 1: `granularidade`, `periodos`, `linhas` e `colunas.{nome}.nulos`, com `null` para coluna inexistente no período), a lista de colunas da união (`nome`, `dtype_arrow`, `periodo_inicio`, `periodo_fim`) e `perfil_sha256` do JSON canônico. O período vem do caminho Hive (`ano=`/`mes=`); `null_count` e `num_rows` são somados por grupo de linhas e por arquivo do período; as colunas `ano`, `mes`, `uf`, `_origem` e as chaves de partição ficam fora do documento. `derivar_eras(perfil)` agrupa períodos consecutivos com o mesmo conjunto de colunas em `{inicio, fim, n_colunas, entrou, saiu}`. Também `canonical_json`, `perfil_sha256` e `period_from_path`.

### Alterado
- `schema_from_lake` (e o `<dataset>.schema.json`) passa a trazer `periodo_inicio` e `periodo_fim` por coluna quando o dataset tem partição `ano`; as chaves são opcionais e `check_fetcher_docs` não as usa.

### Corrigido
- CI: o `uv sync` do workflow de testes deixa de passar `--index` e `--index-strategy` do índice Quantilica. O pacote não depende de nada que só exista no índice, e o GitHub Pages responde com 503 intermitente quando o caminho não existe, o que derrubava o job.

## [0.22.0] - 2026-11-14

### Adicionado

- `quantilica.core.files.extracted_archive(archive_path, *, target_extensions=None, dir=None)`
  (também em `quantilica.core`): gerenciador de contexto que extrai para
  `mkdtemp(prefix="quantilica_extract_")` (em `dir` ou `TMPDIR`), devolve o
  mesmo caminho que `decompress_archive` e **sempre** remove a raiz da extração
  (sucesso, exceção ou interrupção), subpastas incluídas. A remoção é robusta:
  entrada somente leitura é liberada e tentada de novo, e o que não sair vira
  `RuntimeWarning`, nunca uma exceção que mascara a original.

- `quantilica.core.files.remove_stale_atomic_temps(alvo, *, max_age_hours=None)`:
  apaga `.<nome>.<8 aleatórios>.tmp` **do mesmo alvo** com `mtime` acima de N
  horas (padrão 48 h; `QUANTILICA_TMP_MAX_AGE_HOURS` configura). É chamada antes
  de criar o `.tmp` só nos downloads em streaming: `write_stream_atomic` e os
  downloads de `HttpClient`/`AsyncHttpClient`. `write_bytes_atomic` (e com ele
  `write_text_atomic` e os manifests) **não** varre a pasta: os `.tmp` dele
  vivem milissegundos e um `scandir` por gravação custaria 100 a 200 s numa
  pasta de 29 mil entradas. A idade precisa ser finita e de pelo menos 6 h:
  `nan`, `inf` e valor abaixo do piso voltam ao padrão de 48 h com aviso (nunca
  viram "apague tudo"); `<= 0` desliga a limpeza. Um `.tmp` recente (outro
  processo baixando o mesmo arquivo), de outro alvo ou symlink nunca é tocado;
  falha ao remover vira aviso no log, nunca erro do download. Cobre o resíduo de
  `timeout`/`SIGTERM` que mata o download antes do `finally`.

### Alterado

- `decompress_archive(output_dir=None)` passa a emitir `DeprecationWarning`
  quando ela mesma cria a pasta temporária (o chamador é quem a remove, e a raiz
  não é `resultado.parent` quando o arquivo tem subpastas: `rmtree(inner.parent)`
  deixava `quantilica_extract_*` para trás). Se a extração falha nesse caminho,
  a pasta criada é removida antes de o erro subir. Com `output_dir` explícito
  nada muda: a pasta continua do chamador e nunca é removida.

## [0.21.0] - 2026-11-14

### Adicionado

- `quantilica.core.registry`: registro v2, com três camadas.
  `IdentidadePacote` (distribuição, módulo, repositório, entry points,
  `source_id`, versão: derivada dos metadados da distribuição, nunca
  declarada); `RegistroEcossistema` e `Renome` (fatos do ecossistema:
  `docs_pasta`, `vitrine`, `ci_integracao`, `json_leve`, `mascote`,
  `health_url` e `historico` de renomes); `carrega_registro_ecossistema(path)`
  valida o `registro.toml` (vocabulário `DOCS_PASTAS`, URL, data ISO, id fora do
  export é erro); `check_identidade` aponta distribuição fora da regra
  `<id>-fetcher` que o `historico` não explica; `registry_sha256` e o campo
  `sha256` do registro.
- `build_registry(infos, identidades=None, ecossistema=None, extras=None)` junta
  as camadas, ordena por id e calcula o `sha256` do conteúdo. `FetcherInfo` não
  muda.

### Alterado

- `REGISTRY_VERSION` sobe para 2. Os campos da versão 1 mantêm nome e formato; a
  versão 2 só acrescenta (campos novos e `sha256`). Leitor que exige
  `version == 1` precisa aceitar 2.

## [0.20.0] - 2026-11-10

### Adicionado

- `FetcherInfo.redistribuicao` (`"aberta"` | `"restrita"` | `None` = não
  avaliada, vocabulário `REDISTRIBUICOES`) e `restricao_nota` (motivo curto).
  `to_dict()`/`from_dict()` os incluem; dicionário antigo, sem os campos, segue
  válido. `REGISTRY_VERSION` continua 1: campo opcional novo é aditivo.
- `is_redistributable(info)`: `False` só para fonte marcada como `restrita`.

## [0.19.0] - 2026-11-10

### Adicionado

- `quantilica.core.registry`: modelo do registro de fetchers. `FetcherInfo`
  (id canônico, apelidos, nome, órgão, licença, página, cadência, domínio) com
  validação e `to_dict()`/`from_dict()`, as dataclasses de catálogo
  `DatasetEntry` e `GroupInfo` (união dos campos das cópias nos pacotes) e as
  funções puras `resolve_alias`, `check_unique` e `build_registry`
  (`{"version": 1, "fetchers": [...]}`, ordenado por id).

## [0.18.0] - 2026-11-08

### Adicionado

- `quantilica.core.docs`: verificação da norma de documentação dos dados dos fetchers. `check_fetcher_docs(docs_dir, datasets, source_id)` devolve os problemas (erros e avisos) da pasta `docs/` de um fetcher e `assert_fetcher_docs(...)` serve de teste-padrão no pytest: página por dataset e vice-versa, cabeçalho YAML no esquema da norma, as nove seções na ordem, esquema de referência (`<id>.schema.json`), partições coerentes e dicionário de variáveis que cobre exatamente as colunas do esquema. `parse_dataset_page`, `render_ficha` e `update_ficha` leem o cabeçalho e regeneram a ficha técnica; `schema_from_lake` e `write_schema` geram o esquema de referência lendo só os rodapés dos Parquet do lake.
- Extra opcional `docs` (`pip install "quantilica-core[docs]"`) com `pyyaml` e `pyarrow`, necessários só para `quantilica.core.docs`.

## [0.17.0] - 2026-11-06

### Corrigido

- `download_with_manifest` (sync e async) não aceita mais como completo um download truncado quando o servidor responde sem `Content-Length` (`Transfer-Encoding: chunked`). O tamanho esperado passa a vir do total do `Content-Range` (qualquer diferença é erro) ou, na falta dele, do sufixo de um `ETag` no formato `"<mtime>-<tamanho>"` (heurístico: só um download menor conta como truncado). A transferência incompleta é retentada com retomada por `Range`; esgotadas as tentativas, levanta o novo `IncompleteDownloadError` (subclasse de `StorageError`) sem promover o arquivo nem gravar o manifest. Respostas com `Content-Encoding` diferente de `identity` não são verificadas.

- `check_payload(..., require_final_newline=True)` rejeita `.csv`, `.tsv` e `.txt` que não terminam em quebra de linha (`CorruptPayloadError`). O `download_with_manifest` ativa a regra só quando não foi possível verificar o tamanho do download (sem `Content-Length`, `Content-Range` nem `ETag` com tamanho); o padrão de `check_payload` não muda. `.tsv` passa a ser tratado como arquivo de dados (rejeita página HTML).

## [0.16.1] - 2026-11-06

### Corrigido

- `decompress_archive` não escolhe mais, entre vários arquivos extraídos, lock files do Office (`~$*`), checksums (`md5_*`), `Thumbs.db`, `.DS_Store` nem entradas de `__MACOSX/`. A escolha nos demais casos não muda.

- `download_with_manifest(deduplicate_by_sha256=True)` também deduplica contra arquivos legados sem o carimbo `@AAAAMMDD` no nome (mesma chave lógica e extensão, por exemplo `X.zip` contra `X@20261104.zip`). O SHA-256 do legado vem do manifesto ou, se não houver, é calculado do arquivo. Antes, o sync criava uma versão `@<hoje>` com conteúdo idêntico (caso dos ZIPs do sigtap). `file_key()` e `composite_file_key()` não mudam.

## [0.16.0] - 2026-11-03

### Adicionado

- `lake.partition_types_for()`, `lake.composite_file_key()` e `lake.CANONICAL_PARTITION_TYPES`: tipos canônicos das chaves de partição do lake e chave de arquivo composta (arquivo mais membro, como a aba de uma planilha). `storage.format_partition_token()` e `BaseDataRepository.path_for_entry()` montam o token de partição ISO 8601 (ano, semestre, trimestre, mês, geografia) e o caminho de destino de uma entrada, para os repositórios de dados dos coletores concordarem entre si.
- `validate_payload_signature()`, `expected_format_for_path()`, `ExpectedFormat`, `InvalidPayloadSignatureError` e `EmptyPayloadError`: conferem a assinatura do conteúdo baixado contra o formato esperado, rejeitando página de erro ou bloqueio de firewall servida com HTTP 200, arquivo vazio e ZIP/XLSX corrompido. `download_with_manifest()` (síncrono e assíncrono) chama a conferência antes de gravar o arquivo (parâmetros `expected_format`, `expect_header`, `max_bytes` e `allow_header_only`, este último ligado por padrão).
- `download_with_manifest(deduplicate_by_sha256=True)`: depois do download, compara o SHA-256 com os arquivos já gravados no mesmo diretório com o mesmo nome lógico (só a data `@AAAAMMDD` difere) e devolve o existente, sem criar uma versão nova do mesmo conteúdo.
- `sync.FreshnessPolicy` (`head_or_manifest`, `head_fallback_get`, `remote_only`) e o parâmetro `policy` de `HttpFreshnessProbe`. Com `remote_only` a frescura é decidida pelo conteúdo (SHA-256) e a sonda não faz nenhuma requisição.
- `HttpClient` e `AsyncHttpClient` aceitam `host_policies` (`http.HostPolicy`: intervalo mínimo, concorrência máxima, prazo total, limite de redirecionamentos e nova tentativa em fim de conexão TLS por host). `HttpClient` ganha `http2` (desligado por padrão, para não travar em servidores com HTTP/2 mal implementado) e `jitter`; `AsyncHttpClient` ganha `min_interval`. `exceptions.TooManyRedirects` sinaliza o excesso de redirecionamentos.
- `retry`: o cabeçalho `Retry-After` das respostas com status de nova tentativa (408, 429, 5xx) passa a ser respeitado como espera entre tentativas, e `RetryableHttpStatusError` ganha `retry_after`.
- `ckan.CkanClient`, `ckan.pick_resources()` e `exceptions.CkanError`: cliente da API v3 de portais CKAN (`status_show`, `package_show`, `package_search` paginado).
- `http.remote_zip_members()` e `http.ZipMember`: lista os membros de um ZIP remoto por requisições `Range`, sem baixar o arquivo inteiro.
- `DownloadManifest` ganha os campos opcionais `content_sha256` e `normalizer`.

### Corrigido

- O teste do limite de taxa tolera a resolução do relógio no Windows.

## [0.15.0] - 2026-10-30

### Adicionado

- `lake.select_current()`: escolhe a versão vigente de cada arquivo bruto. A chave é o diretório mais `file_key()`, e a versão é a data `@AAAAMMDD` ou `@AAAAMMDDTHHMMSS` do nome; o arquivo sem data é a versão mais antiga possível, e arquivos de formatos diferentes (gêmeos) da mesma versão ficam juntos. O manifesto (`.manifest.json`) acompanha o arquivo escolhido. `exclude` aceita `sha256` (lido do manifesto, e só calculado se não houver) e caminhos relativos, e é aplicado depois da escolha: excluir a versão mais nova não traz de volta uma anterior.
- `lake.materialize_view()` e `lake.ViewSummary`: criam uma árvore com o mesmo layout do bruto, só com a versão vigente de cada arquivo e o manifesto dela, por `hardlink`, `symlink` ou `copy`. Quando o modo pedido falha (outro volume, Windows sem permissão para symlink), recua de hardlink para symlink e para cópia. Pode ser repetida sem duplicar nada e remove da visão o que deixou de ser vigente.
- `lake.LakeConverter` (`typing.Protocol`, verificável com `isinstance`) formaliza o contrato do conversor registrado no entry point `quantilica.lake`, sem exigir mudança dos conversores existentes. Ganha o método opcional `inventory(input_dir)`, que devolve uma lista de `lake.Planned` (arquivo, dataset de destino e motivo de ignorar: `gemeo`, `nao_tabular` ou `superado`). `lake.converter_inventory()` chama o método e devolve `None` para o conversor que não o implementa.

## [0.14.1] - 2026-10-30

### Corrigido
- `lake.file_key` reconhece a extensão `.dbc` (DBF comprimido do DATASUS) e tira dela a
  data de publicação, como nas demais: `sih-rd_202001-sp@20200301.dbc` vira
  `sih-rd_202001-sp`. Antes, cada republicação de um DBC ganhava uma chave nova, e a
  versão anterior continuava no lake ao lado da nova.

## [0.14.0] - 2026-10-29

### Adicionado

- `files.check_payload()` e `exceptions.CorruptPayloadError`: rejeitam o download cujo conteúdo contradiz o nome (página HTML salva como `.csv`/`.zip`, ZIP ou XLSX com CRC inválido, 7z que falha no `7z t`). Os downloads HTTP e FTP chamam a checagem antes de substituir o arquivo e de gravar o sidecar, então um arquivo quebrado não chega a ser registrado; no FTP o erro é transitório e o download é refeito. `write_stream_atomic` ganha o parâmetro `validate`.

### Alterado

- `lake.dataset_lock()` passa a dar exclusão mútua também no Windows, com `msvcrt.locking` no primeiro byte de `<dataset>/.lock`; antes era um no-op sem `fcntl`, e dois conversores no mesmo dataset podiam gravar `_dataset.json` ao mesmo tempo.

## [0.13.0] - 2026-10-27

### Adicionado

- `lake`: novo módulo `quantilica.core.lake`, sem dependências novas, com o contrato de layout do lake Parquet particionado no estilo Hive: `lake_root()` (`QUANTILICA_LAKE_DIR`, com fallback para `QUANTILICA_DATA_DIR/lake` e `~/data/lake`), `file_key()`, `encode_partition_value()`, `partition_dir()` e `parse_partition_path()`, `DatasetDescriptor` (leitura e escrita atômica de `_dataset.json`), `dataset_lock()` (`flock` em `<dataset>/.lock`, sem efeito onde não há `fcntl`) e `load_lake_converter()` (entry point `quantilica.lake`). Tudo exportado em `quantilica.core`.

## [0.12.1] - 2026-10-19

### Corrigido

- `files`: `check_free_space` não cria mais diretórios. Antes, um caminho sem extensão era tratado como diretório e recebia `mkdir`. Num alvo de download sem extensão (por exemplo, um arquivo nomeado pelo texto de um link, como "API pública"), a pasta era criada no lugar do arquivo e o download falhava com `IsADirectoryError` no `os.replace` final. Agora o espaço livre é medido no ancestral existente mais próximo.

## [0.12.0] - 2026-10-18

### Adicionado

- `manifests`: `read_manifest_sidecar(target)` para leitura resiliente do sidecar `<target>.manifest.json`, com retorno `None` quando o sidecar não existe ou está corrompido (com warning) e preenchimento automático de `size_bytes` e `path` a partir do arquivo de origem quando omitidos.

## [0.11.0] - 2026-10-14

### Adicionado

- `http`: `max_resumes` (keyword-only, padrão `DEFAULT_MAX_RESUMES = 1000`) em `HttpClient` e `AsyncHttpClient`. O retry de `download_with_manifest` passou a considerar progresso: uma tentativa que falha depois de avançar o arquivo parcial, com o servidor honrando `Range`, não consome `attempts`; fica limitada por `max_resumes` (excedido, levanta `RetryError`) e espera só `retry_base_delay` entre as retomadas. Reinício do zero (servidor ignora `Range`), parcial divergente e `416` continuam consumindo tentativas. Resolve servidores que derrubam a conexão a cada poucos MB (por exemplo `balanca.economia.gov.br`, reset a cada ~3,8 MB).
- `http`: `DEFAULT_MAX_RESUMES` exportado em `__all__`.

## [0.10.1] - 2026-10-08

### Corrigido

- `http`: `is_remote_more_recent`, `_head_fresh` e `download_with_manifest`
  verificam o sidecar `<target>.manifest.json` quando o arquivo local de dados
  não existe (sem retenção local), evitando re-download redundante quando o
  remoto permanece inalterado (`manifest-fresh`).
- `http`: `download_with_manifest` inicializa `etag` e `last_modified` a partir
  dos headers da resposta GET de streaming caso o HEAD retorne 404, prevenindo
  `UnboundLocalError`.
- `manifests`: `DownloadManifest.read_json` valida que o conteúdo parseado é
  um dicionário antes de instanciar a classe.

## [0.10.0] - 2026-10-07

### Adicionado

- `http`: `VerifyOption = bool | str | ssl.SSLContext` — `HttpClient` e
  `AsyncHttpClient` aceitam caminho de CA bundle ou `SSLContext` além de
  booleano no parâmetro `verify`.
- `http`: `resolve_verify_from_env() -> bool | str` — resolve verificação TLS
  a partir do ambiente (`QUANTILICA_CA_BUNDLE` tem precedência;
  `QUANTILICA_SSL_VERIFY` com `0/false/no/off` desliga, caminho usa como
  bundle; padrão `True`).
- `http`: resume com `Range` em `download_with_manifest` (sync e async) — o
  parcial sobrevive entre tentativas; servidor que ignora `Range` volta a
  restart-from-zero; 416 reinicia uma vez.
- `http`: `is_remote_more_recent(response, local_path, check_size=True)` —
  predicado público de freshness compartilhado entre download e verificação
  (alias `_is_remote_more_recent` mantido).

## [0.9.0] - 2026-10-03

### Adicionado

- `files`: `decompress_archive(archive_path, output_dir=None, target_extensions=None) -> Path` — extração canônica de arquivos compactados para os fetchers. ZIP via `zipfile` com proteção *Zip Slip* (todos os membros validados contra o diretório de destino); TAR/TGZ/TBZ/TXZ via `tarfile` com `filter='data'` (Python >= 3.12); fallback transparente para o binário externo `7z` (`.7z`, `.rar` e formatos não suportados nativamente) com `StorageError` claro quando o binário está ausente ou falha. Com `target_extensions` (ex.: `('.csv', '.xls')`), retorna o primeiro arquivo de dados compatível; sem filtro, retorna arquivo único, o primeiro arquivo de dados comum, ou o diretório de destino quando há múltiplos arquivos. Exportado também via `quantilica.core`.
- `ftp`: `parse_ftp_list_line(line) -> tuple[str, int, datetime] | None` — parser canônico de listagens de diretório FTP legadas nos formatos IIS/Windows (`MM-DD-YY  HH:MMAM|PM  SIZE NAME`, com `<DIR>` para diretórios) e UNIX `ls -l` (permissões, tamanho, mês, dia, ano-ou-hora; ano retroativo quando a hora cai no futuro). Retorna `(filename, size_bytes, modified_dt)` apenas para arquivos regulares; retorna `None` para diretórios, links/dispositivos, `total` e linhas vazias/inválidas. Exportado também via `quantilica.core`.

### Alterado

- `http`: `_RateLimiter` promovida à API pública como `RateLimiter` (elimina importação de símbolo privado nos fetchers, ex. `sidra-fetcher`). Alias retrocompatível `_RateLimiter = RateLimiter` mantido. `RateLimiter` e `HttpClient` (que continua consumindo o limiter via `min_interval`) exportados em `http.__all__` e via `quantilica.core`.

## [0.8.1] - 2026-10-02

### Adicionado

- `sync`: `IncrementalSyncStrategy(policy, force)` — wrapper canônico de política incremental sobre `should_skip` (método `strategy.should_skip(target_path, remote_stat=...)`), para pipelines delegarem a decisão de skip a um único objeto de política. Exportado também via `quantilica.core`.

## [0.8.0] - 2026-10-02

### Adicionado

- `sync`: novo módulo de sincronização com `RemoteStat` (metadata remota normalizada: `size`, `last_modified`, `etag`), protocolo `FreshnessProbe`, probes concretos `HttpFreshnessProbe` (HEAD com fallback GET; captura `Content-Length`/`Last-Modified`/`ETag`) e `FtpFreshnessProbe` (`SIZE`/`MDTM` sobre `FtpClient`, MDTM interpretado como UTC), `should_skip(target, stat, policy, force)` com políticas `freshness` (padrão), `strict_manifest`, `exists` e `never`, e `is_manifest_valid(manifest_path)` (valida `sha256` + `size_bytes` do sidecar contra o artefato em disco). Símbolos exportados também via `quantilica.core`.
- `manifests`: `write_manifest_sidecar(target, manifest)` pública, que grava o sidecar no formato `<target>.manifest.json` (escrita atômica) e retorna o `Path`; `manifest_sidecar_path` e constante `MANIFEST_SIDECAR_SUFFIX` auxiliares; alias `ExecutionManifest = RunManifest` para compatibilidade (`http.py` e `ftp.py` reutilizam o helper).
- `HttpClient`: parâmetro `min_interval: float = 0.0` (rate-limiting thread-safe por requisição) com `_RateLimiter` nativo — o lock rápido só reserva o próximo slot e o `sleep` acontece fora do lock; rate-limit aplicado em `request`, `stream` e no fallback GET de `head_or_get`.

## [0.7.1] - 2026-09-28

### Corrigido

- `FtpClient.download_with_manifest` passa a emitir o contrato canônico de progresso `progress(downloaded, total)` (`ProgressCallback`, igual ao HTTP) em vez de `progress(n)` — corrige `TypeError` que abortava todo download FTP com barra de progresso (datasus, pdet) no primeiro chunk.
- Conexão FTP de saída (`_connected`) suprime falha de `quit()` pós-RETR (ex.: IIS com `550 network name no longer available`): download íntegro não vira mais `FetchError`; exceções do corpo propagam intactas.

## [0.7.0] - 2026-09-02

### Adicionado

- `HttpClient` e `AsyncHttpClient` com pooling keep-alive (`httpx2.Limits` 50/20/30s), lifecycle `__enter__/__exit__/close` e `__aenter__/__aexit__/aclose`, `_build_client`/`_get_client`; `with HttpClient() as client:` reutiliza a mesma `httpx2.Client` (elimina 50-100 handshakes em lotes SIDRA/BCB), fora do `with` mantém modo efêmero 100% retrocompatível.
- `emulate_browser: bool = False` — quando `True`, injeta `BROWSER_HEADERS` (Chrome 131, `Accept-Language: pt-BR`) com `Accept-Encoding` travado em `gzip, deflate` (previne `HTTP 406` do BCB).

### Alterado

- `stream()` e `head_or_get` com branch persistente quando em sessão.

## [0.6.0] - 2026-08-30

### Alterado

- **Quebra de compatibilidade (dependência):** migração de `httpx` para `httpx2` (fork mantido pelo Pydantic, API idêntica ao httpx 0.28.1). `HttpClient`/`AsyncHttpClient` agora aceitam e retornam tipos `httpx2` (`httpx2.Response`, `httpx2.Cookies`, transportes `httpx2.BaseTransport`/`httpx2.AsyncBaseTransport`); códigos que injetavam objetos `httpx` devem trocar a importação. Visível também: verificação TLS passa a usar o trust store do sistema operacional (em vez do bundle `certifi`), o logger interno é `httpx2` e o User-Agent padrão de fábrica passa a `python-httpx2/...` (o core já sobrescreve com `quantilica-core`/`BROWSER_HEADERS`).

## [0.5.0] - 2026-08-10

### Adicionado
- Extensão de suporte para cliente de FTP via `FtpClient`.
- Inclusão do parâmetro `data` no método `request` do `HttpClient` e expansão geral das assinaturas.

## [0.4.0] - 2026-08-07
*(Release de remoção do catálogo/CLI do core)*

## [0.3.2] - 2026-07-30

### Corrigido

- Fallback para requisição GET quando o servidor retorna HTTP 403 Forbidden em requisições HEAD (comum em portais do governo como gov.br / ANP).
- A busca da data de última modificação (`Last-Modified`) agora tenta uma requisição GET em caso de falha no HEAD, garantindo nomes de arquivos com timestamp e cacheamento correto.

## [0.3.1] - 2026-07-16

### Corrigido

- Exemplos de import no README (namespace package `quantilica.core.*`, não `quantilica_core.*`)
- Instrução de instalação no README (`pip install quantilica-core`, em vez de git+https)

### Adicionado

- Primeiro release público no PyPI

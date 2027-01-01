# VoiceStudio para agentes

Serviço opcional do fork, separado do dashboard. O backend local e as licenças permanecem intactos. O servidor aceita uma GPU e um trabalho por vez. Sem fila invisível ou repetição automática de uma clonagem. O agente recebe erro de indisponibilidade quando a GPU sai. As respostas do Caju usam sua fila já existente. Um agente MCP pode usar voz sem essa fila.

## Instalação privada

Use Python 3.12 em um ambiente virtual separado do backend. Na raiz do fork, execute os comandos abaixo.

```sh
python -m pip install -r agent_gateway/requirements.txt
python -m unittest -v agent_gateway.test_integration
python -m uvicorn agent_gateway.server:create_app --factory --host 0.0.0.0 --port "$PORT" --workers 1 --no-access-log --ws-max-size 3300000
```

Exija TLS no proxy. Use apenas uma instância. A sessão WebSocket e o cancelamento vivem na memória do processo. O serviço não grava o áudio. Os perfis criados ficam no backend da sessão. Faça backup privado antes de encerrar, com o consentimento apropriado.

- `VOICE_AGENT_KEYS` recebe no cofre um objeto JSON com nomes de agente e tokens distintos, gerados com pelo menos 32 bytes aleatórios cada. Reserve `operator` para clonar e controlar a GPU. As demais chaves podem usar todos os perfis deste estúdio privado, transcrever, consultar estado e cancelar a própria fala. Para revogar, remova a entrada e reinicie. Não habilite clientes de terceiros sem isolamento adicional.
- `VOICE_WORKER_PUBLIC` recebe somente a chave pública Ed25519 em hexadecimal. A chave privada permanece nos Secrets do notebook. O worker assina um desafio de uso único. O host do MCP vem de `RENDER_EXTERNAL_HOSTNAME` ou de `VOICE_HOST` sem esquema.
- No servidor da PWA, defina `VOICE_STUDIO_URL` com a origem HTTPS sem barra final e `VOICE_STUDIO_KEY` com a chave dedicada que o gateway recebe em VOICE_PANEL_KEY. Essa chave permite somente status, síntese com o perfil Jarvis e transcrição habilitada. Os clientes MCP usam chaves separadas. Nunca use variáveis VITE para segredos. O adaptador direto antigo tem prioridade enquanto conectado. Encerre a sessão antiga antes do teste integrado do gateway.
- O Render verifica `/healthz` independentemente da GPU. Para confirmar a GPU use `GET /v1/status` autenticado e exija conexão, CUDA e o perfil exato. A conexão pode estar ociosa ou ter sido interrompida entre o status e o pedido.

## Caju e outros clientes

Use Streamable HTTP em `/mcp` com o cabeçalho Authorization Bearer do agente. Consulte `voice_health`, `gpu_status` ou `voice_status`. Liste perfis com `voice_list`. Em `voice_speak`, forneça text e opcionalmente profile_id e language. O padrão é o perfil Jarvis PT em português. O resultado MCP é um AudioContent WAV, destinado a frases curtas. Use `voice_stop` para interromper a operação. O player precisa também cancelar os buffers locais.

Para baixa latência, POST em `/v1/speech` com o mesmo JSON e Accept application/x-ndjson. Cada linha audio contém pcm em base64, PCM16 little-endian mono de 24 kHz. A linha done confirma samples. Descarte o fluxo se faltar done, houver erro ou a contagem divergir. Sem esse Accept a API devolve WAV. O backend original gera incrementalmente por sentença ou pelo streaming nativo do modelo. O tempo até o primeiro bloco consta no evento first_pcm. A PWA mede até o agendamento do primeiro bloco. Nenhum desses tempos mede a saída física do alto-falante.

`voice_transcribe` usa recording com audio_base64 e language. `voice_clone` usa reference com os mesmos campos, name, ref_text e consent verdadeiro. A API equivalente recebe o objeto interno em `POST /v1/transcriptions` ou `POST /v1/voices`. Use somente amostras autorizadas. Máximo de 2,1 MB. As rotas nativas de perfis e transcrição fazem o processamento. Habilite enable_stt no worker somente após instalar e testar o modelo ASR. O navegador tem VAD por energia no modo gravador. O fluxo atual é por turnos e permite interrupção ao tocar Falar. Não há promessa de duplex simultâneo.

## Kaggle e recuperação

A CLI oficial requer autenticação. Guarde KAGGLE_API_TOKEN apenas no cofre do controlador privado autorizado. Não passe o valor como argumento. Verifique o estado antes de iniciar.

```sh
python -m pip install kaggle
kaggle kernels status maxmllermateusishida/caju-jarvis-voz
kaggle kernels pull maxmllermateusishida/caju-jarvis-voz -p private-original -m
python -m agent_gateway.prepare_notebook private-original private-next
```

Execute o preparo em diretórios privados fora do Git. Ele não publica o notebook. A cópia exige a estrutura de seis células da V15, mantém a verificação do WAV e das licenças, fixa uma revisão do fork e usa o worker de homologação no lugar da consulta ao painel. Revise o endereço e a revisão antes de promover. Valide se o segredo está associado à execução em lote. Uma leitura autenticada pela CLI não garante que o Kaggle Secret será disponibilizado ao kernel. Sem a associação, o worker não inicia. Preserve o original para rollback.

Para habilitar `gpu_start` no controlador, instale a CLI e configure VOICE_NOTEBOOK_DIR com a cópia revisada, somente leitura, e o token apenas em ambiente autorizado. O comando consulta o estado e só tenta push para o notebook privado fixado após estado terminal. Uma tentativa tem limite de 3600 s e intervalo mínimo de 900 s neste processo. Erros de cota, autenticação e estados desconhecidos exigem verificação antes de outra tentativa. Um reinício perde o intervalo local. Após submissão, aguarde o status pronto com espera progressiva. Não faça novo push durante a fila. O caminho de homologação não recebe o token do Caju.

O worker reaproveita o modelo aquecido pelo teste nativo, encerra após 600 s sem trabalho ou no limite de sessão, e tenta reconectar com espera crescente. A última célula deve encerrar o notebook. Para desligar, use voice_stop e depois gpu_stop como operador. A confirmação de envio não comprova liberação da GPU. Confira kernels status. Se o worker estiver offline, o controle não encerra um job remoto pelo socket. Não mantenha uma sessão indefinidamente.

## Validação e reversão

Execute `python -m agent_gateway.probe` com VOICE_STUDIO_URL e VOICE_STUDIO_KEY no ambiente privado. VOICE_PRIVATE_OUTPUT pode indicar um diretório privado vazio para escuta dos dois WAVs. Verifique o timbre, a origem, o tempo aquecido e a reprodução no dispositivo. Teste ainda um perfil novo com consentimento, transcrição, cancelamento, perda e retomada da GPU e a resposta do Caju. Uma resposta HTTP isolada não aprova a versão.

As Actions validam o serviço e só enviam o hook com o SHA aprovado em VOICE_RELEASE_SHA e o segredo VOICE_RENDER_HOOK. Reexecute o workflow do push após liberar a revisão. Para reverter, remova o SHA, restaure o deploy anterior, retire a configuração opcional do gateway da PWA e restaure o notebook privado anterior. Não substitua a chave do Caju nem altere o LTX.

Uso privado e não comercial para o modelo [OmniVoice](https://huggingface.co/k2-fsa/OmniVoice). Confira as condições do [tokenizador](https://huggingface.co/eustlb/higgs-audio-v2-tokenizer) e das demais dependências antes de qualquer outro uso. Preserve a licença AGPL do fork e o processamento de marcação sintética do backend.

### Conferência dos serviços na Render

Ative VOICE_CHECK_MCP=1 para executar uma única verificação por inicialização com o cliente MCP oficial na porta do processo. Use a entrada jarvis de VOICE_AGENT_KEYS, separada da chave do painel. O evento mcp_startup mede autenticação, descoberta das dez ferramentas e leitura de estado, sem iniciar GPU. Na PWA, VOICE_CHECK_ON_START=1 consulta a API uma vez via HTTPS e registra studio_connect. O campo ms desses eventos mede a consulta, sem incluir síntese. O token do painel não concede acesso ao MCP.

Para o teste privado de voz, habilite VOICE_TEST_WAV=1 junto com VOICE_CHECK_MCP=1 e VOICE_TEST_UNTIL em homologação. Informe o horário de expiração em segundos Unix. Sem prazo, o teste fica desligado. Na primeira conexão ociosa do perfil Jarvis por processo, o cliente MCP gera uma frase curta e verifica o WAV em memória. O evento mcp_wav registra amostras, bytes e duração da chamada. Em seguida, a chave restrita do painel testa o streaming da API via loopback. O evento panel_pcm exige múltiplos blocos, áudio não nulo e contagem final correta. Registra o tempo até o primeiro bloco e até o fim. O teste pode ocorrer novamente se o serviço reiniciar antes do prazo. Não inicia GPU, não mede o alto-falante e não confirma timbre.

### Janela avulsa no Japão

No controlador privado do Caju, use a CLI autenticada pelo cofre, VOICE_NOTEBOOK_DIR com a cópia preparada e VOICE_WINDOW_STATE com uma pasta privada persistente fora do Git. Agende uma chamada no horário de início, no fuso Asia/Tokyo. Os dois argumentos são datas e horas locais com ano, mês e dia explícitos. Para uma janela que cruza a meia-noite, use o dia seguinte no segundo argumento.

```sh
python -m agent_gateway.window "$INICIO_JST" "$FIM_JST"
```

Formato de ambos os argumentos YYYY-MM-DDTHH:MM. Uma janela aceita entre 6 e 60 minutos. A chamada não aguarda o início e não cria recorrência. O controlador rejeita estado desconhecido, fila e execução ativa. Ele registra a tentativa antes do push. Se o envio falhar ou perder a resposta, verifique o estado e a versão no Kaggle antes de qualquer ação. Se houver trava abandonada por falha do processo, confirme que não existe outro controlador ativo antes de removê-la.

A CLI limita o tempo solicitado. O notebook também recusa aquecimento quando sobram cinco minutos ou menos e encurta o tempo do worker se a fila atrasar. O limite de inatividade de dez minutos permanece em vigor. A sessão pode acabar antes da hora final. O tempo de alocação, instalação e liberação pelo Kaggle pode ultrapassar a janela. Isso não reserva GPU nem garante um horário exato. Não execute em paralelo com o agendador nativo ou o controle manual. Verifique a associação ao Secret após cada troca de versão.

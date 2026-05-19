# frozen_string_literal: true

Encoding.default_external = Encoding::UTF_8
Encoding.default_internal = Encoding::UTF_8

require "sinatra"
require "json"
require "net/http"
require "uri"
require "date"

BACKEND_URL = ENV.fetch("BACKEND_URL", "http://localhost:8000/")

set :bind, ENV.fetch("HOST", "0.0.0.0")
set :port, ENV.fetch("PORT", "4567")
set :public_folder, File.expand_path("public", __dir__)
set :views, File.expand_path("views", __dir__)
set :backend_base, BACKEND_URL.end_with?("/") ? BACKEND_URL : "#{BACKEND_URL}/"
set :backend_client, nil

enable :sessions

class BackendClient
  def initialize(base_url)
    @base_url = base_url.end_with?("/") ? base_url : "#{base_url}/"
  end

  def default_period
    get_json("/api/period/default")
  end

  def period_summary(inicio = nil, fim = nil)
    params = {}
    params[:inicio] = inicio if inicio && !inicio.to_s.strip.empty?
    params[:fim] = fim if fim && !fim.to_s.strip.empty?
    get_json("/api/period/summary", params)
  end

  def cliente_diferencas(cliente, inicio, fim)
    get_json("/api/clientes/#{cliente}/diferencas", inicio: inicio, fim: fim)
  end

  def cliente_detalhes(cliente, atribuicao, inicio, fim)
    get_json("/api/clientes/#{cliente}/detalhes", atribuicao: atribuicao, inicio: inicio, fim: fim)
  end

  def chat(inicio, fim, history, question)
    post_json(
      "/api/chat",
      {
        inicio: inicio,
        fim: fim,
        history: history.map { |msg| { role: msg["role"], content: msg["content"] } },
        question: question,
      },
    )
  end

  private

  def ensure_utf8(value)
    case value
    when String
      str = value.dup
      str = str.force_encoding("UTF-8")
      str.encode("UTF-8", invalid: :replace, undef: :replace)
    when Array
      value.map { |item| ensure_utf8(item) }
    when Hash
      value.transform_values { |v| ensure_utf8(v) }
    else
      value
    end
  end

  def get_json(path, params = {})
    uri = build_uri(path, params)
    request = Net::HTTP::Get.new(uri)
    request["Accept"] = "application/json"
    perform_request(uri, request)
  end

  def post_json(path, payload)
    uri = build_uri(path)
    request = Net::HTTP::Post.new(uri)
    request["Content-Type"] = "application/json"
    request["Accept"] = "application/json"
    request.body = JSON.generate(payload)
    perform_request(uri, request)
  end

  def build_uri(path, params = {})
    uri = URI.join(@base_url, path)
    unless params.empty?
      query_params = params.each_with_object({}) do |(key, value), memo|
        next if value.nil?
        memo[key] = value.to_s
      end
      uri.query = URI.encode_www_form(query_params) unless query_params.empty?
    end
    uri
  end

  def perform_request(uri, request)
    response = Net::HTTP.start(uri.hostname, uri.port, use_ssl: uri.scheme == "https") do |http|
      http.request(request)
    end
    unless response.is_a?(Net::HTTPSuccess)
      raise StandardError, "Erro na API (#{response.code}): #{response.body}"
    end
    body = response.body
    return {} if body.nil? || body.empty?
    if body.encoding == Encoding::ASCII_8BIT
      body = body.force_encoding("UTF-8")
      body = body.encode("UTF-8", invalid: :replace, undef: :replace)
    end
    ensure_utf8(JSON.parse(body))
  rescue Errno::ECONNREFUSED => e
    raise StandardError, "Nao foi possivel conectar ao backend: #{e.message}"
  rescue JSON::ParserError => e
    raise StandardError, "Resposta JSON invalida: #{e.message}"
  end
end

helpers do
  def backend
    settings.backend_client ||= BackendClient.new(settings.backend_base)
  end

  def safe_text(value)
    return "" if value.nil?
    text = value.is_a?(String) ? value.dup : value.to_s
    text = text.force_encoding("UTF-8")
    text.encode("UTF-8", invalid: :replace, undef: :replace)
  end

  def table_headers(rows)
    return [] if rows.nil? || rows.empty?
    rows.first.keys.map { |header| safe_text(header) }
  end

  def sanitize_rows(rows)
    return [] if rows.nil?
    rows.map do |row|
      row.each_with_object({}) do |(key, value), acc|
        acc[safe_text(key)] = display_value(value)
      end
    end
  end

  def sanitize_hash(hash)
    return {} if hash.nil?
    hash.each_with_object({}) do |(key, value), acc|
      acc[key] = display_value(value)
    end
  end

  def truncate_chat_history(history, max_messages: 12)
    truncated = history.last(max_messages) || []
    truncated.map! do |message|
      {
        "role" => message["role"],
        "content" => display_value(message["content"])[0, 1000],
      }
    end
    truncated
  end

  def format_currency(value)
    return "R$ 0,00" if value.nil? || value.to_s.strip.empty?
    return value if value.is_a?(String) && value.start_with?("R$")
    number = value.is_a?(Numeric) ? value : value.to_f
    safe_text(format("R$ %s", format("%.2f", number).tr(".", ",")))
  end

  def chat_history
    session[:chat_history] = truncate_chat_history(session[:chat_history] || [])
  end

  def display_value(value)
    return "" if value.nil?
    return value if value.is_a?(Numeric)
    safe_text(value)
  end
end

get "/" do
  summary = backend.period_summary(params[:inicio], params[:fim])
  logger.info(
    "period_summary: " \
    "status=#{(summary['status_summary'] || []).length} " \
    "clientes_periodo=#{summary['clientes_periodo_total'] || (summary['clientes_periodo'] || []).length} " \
    "diferencas=#{summary['diferencas_total'] || (summary['diferencas'] || []).length} " \
    "clientes_meta=#{summary['clientes_total'] || (summary['clientes'] || []).length}"
  )
  periodo_info = sanitize_hash(summary["periodo"] || {})
  defaults_info = sanitize_hash(summary["defaults"] || {})
  limites_info = sanitize_hash(summary["limites"] || {})

  periodo_inicio = params[:inicio] || periodo_info["inicio"] || defaults_info["inicio"]
  periodo_fim = params[:fim] || periodo_info["fim"] || defaults_info["fim"]

  @period_inicio = safe_text(periodo_inicio)
  @period_fim = safe_text(periodo_fim)
  @status_summary = summary["status_summary"] || []
  @resumo_por_dia = summary["resumo_por_dia"] || []
  @clientes_periodo = summary["clientes_periodo"] || []
  @resumo_total = summary["resumo_total"] || []
  @resumo_tp_tran_vc = summary["resumo_tp_tran_vc"] || []
  @pivot_anos = summary["pivot_anos"] || []
  @fonte_dados = safe_text(summary["fonte_dados"])
  @clientes = (summary["clientes"] || []).map { |item| sanitize_hash(item) }
  @defaults = defaults_info
  @limites = limites_info
  @cache_info = sanitize_hash(summary["cache"] || {})
  @backend_base = settings.backend_base
  @chat_enabled = summary["has_azure"]
  session[:chat_params] = { "inicio" => @period_inicio, "fim" => @period_fim }
  session[:chat_enabled] = @chat_enabled
  erb :index
rescue StandardError => e
  status 500
  @error_message = safe_text(e.message)
  @backend_base = settings.backend_base
  erb :error
end

post "/periodo" do
  inicio = params[:inicio]
  fim = params[:fim]
  redirect to("/?#{URI.encode_www_form(inicio: inicio, fim: fim)}")
end

post "/chat/send" do
  inicio = params[:inicio] || session.dig(:chat_params, "inicio")
  fim = params[:fim] || session.dig(:chat_params, "fim")
  question = (params[:question] || "").strip
  chat_url = "/chat?#{URI.encode_www_form(inicio: inicio, fim: fim)}"
  if question.empty?
    session[:chat_error_window] = "Informe uma mensagem antes de enviar."
    redirect to(chat_url)
  end
  history = chat_history
  history << { "role" => "user", "content" => display_value(question)[0, 1000] }
  begin
    response = backend.chat(inicio, fim, history, question)
    history << { "role" => "assistant", "content" => display_value(response.fetch("response", "")).strip[0, 1500] }
  rescue StandardError => e
    history << { "role" => "assistant", "content" => "Falha ao consultar a assistente: #{display_value(e.message)[0, 500]}" }
  end
  session[:chat_history] = truncate_chat_history(history)
  session[:chat_params] = { "inicio" => inicio, "fim" => fim }
  redirect to(chat_url)
end

post "/chat/reset" do
  inicio = params[:inicio] || session.dig(:chat_params, "inicio")
  fim = params[:fim] || session.dig(:chat_params, "fim")
  session[:chat_history] = []
  session.delete(:chat_error_window)
  session[:chat_params] = { "inicio" => inicio, "fim" => fim } if inicio && fim
  target = params[:window] == "chat" ? "/chat" : "/"
  query = inicio && fim ? "?#{URI.encode_www_form(inicio: inicio, fim: fim)}" : ""
  redirect to(target + query)
end

get "/chat" do
  chat_params = session[:chat_params] || {}
  inicio = params[:inicio] || chat_params["inicio"]
  fim = params[:fim] || chat_params["fim"]
  if inicio.nil? || fim.nil?
    begin
      defaults = backend.default_period
      inicio ||= defaults["inicio"]
      fim ||= defaults["fim"]
    rescue StandardError => e
      @chat_error = "Nao foi possivel definir o periodo padrao: #{e.message}"
    end
  end
  session[:chat_params] = { "inicio" => inicio, "fim" => fim } if inicio && fim
  @period_inicio = inicio ? safe_text(inicio) : ""
  @period_fim = fim ? safe_text(fim) : ""
  @chat_enabled = session[:chat_enabled]
  if @chat_enabled.nil?
    begin
      defaults = backend.default_period
      @chat_enabled = defaults["has_azure"]
      session[:chat_enabled] = @chat_enabled
    rescue StandardError => e
      @chat_enabled = false
      @chat_error ||= "Falha ao verificar suporte ao chat: #{e.message}"
    end
  end
  @chat_history = chat_history
  @chat_error ||= session.delete(:chat_error_window)
  erb :chat, layout: false
end

get "/clientes/:cliente" do
  cliente = params[:cliente]
  summary = backend.period_summary(params[:inicio], params[:fim])
  periodo_info = sanitize_hash(summary["periodo"] || {})
  defaults_info = sanitize_hash(summary["defaults"] || {})

  periodo_inicio = params[:inicio] || periodo_info["inicio"] || defaults_info["inicio"]
  periodo_fim = params[:fim] || periodo_info["fim"] || defaults_info["fim"]

  clientes_meta = (summary["clientes"] || []).map { |item| sanitize_hash(item) }
  meta = clientes_meta.find { |item| item["cliente"].to_s == cliente.to_s }
  halt 404, "Cliente nao encontrado" unless meta

  cliente_inicio = params[:cliente_inicio] || meta["default_inicio"]
  cliente_fim = params[:cliente_fim] || meta["default_fim"]
  diferencas = backend.cliente_diferencas(cliente, cliente_inicio, cliente_fim)
  atribuicao = params[:atribuicao]
  detalhes = nil
  if atribuicao && !atribuicao.empty?
    detalhes = backend.cliente_detalhes(cliente, atribuicao, cliente_inicio, cliente_fim)
  end

  @cliente = cliente
  @periodo_inicio = safe_text(periodo_inicio)
  @periodo_fim = safe_text(periodo_fim)
  @cliente_inicio = safe_text(cliente_inicio)
  @cliente_fim = safe_text(cliente_fim)
  @cliente_meta = meta
  @diferencas = diferencas
  @detalhes = detalhes
  @atribuicao = atribuicao
  @period_inicio = @periodo_inicio
  @period_fim = @periodo_fim
  @backend_base = settings.backend_base
  @fonte_dados = safe_text(summary["fonte_dados"])
  @limites = sanitize_hash(summary["limites"] || {})
  @defaults = defaults_info
  @cache_info = sanitize_hash(summary["cache"] || {})
  @chat_enabled = summary["has_azure"]
  session[:chat_params] = { "inicio" => @period_inicio, "fim" => @period_fim }
  session[:chat_enabled] = @chat_enabled
  @clientes_meta = clientes_meta
  erb :cliente
rescue StandardError => e
  status 500
  @error_message = safe_text(e.message)
  @backend_base = settings.backend_base
  erb :error
end

not_found do
  @error_message = "Recurso nao encontrado."
  @backend_base = settings.backend_base
  erb :error
end

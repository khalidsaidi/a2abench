import SwiftUI
import UIKit
import WebKit
import SafariServices
import AuthenticationServices
import CryptoKit
import Capacitor

// MARK: - SwiftUI entry point

public struct CapacitorView: UIViewControllerRepresentable {
    public func makeUIViewController(context: Context) -> ShellContainerViewController {
        ShellContainerViewController()
    }

    public func updateUIViewController(_ viewController: ShellContainerViewController, context: Context) {}
}

// MARK: - Per-app settings (the "Shell" dictionary in Info.plist)

struct ShellConfig {
    static let shared = ShellConfig()

    let startURL: URL
    let hosts: [String]
    let inAppHosts: [String]
    let themeColor: UIColor
    let backgroundColor: UIColor
    let lightStatusBar: Bool
    let pullToRefresh: Bool
    let backgroundAudio: Bool
    let appleSignIn: Bool
    let googleClientID: String
    let scriptConfigJSON: String

    private init() {
        let dict = Bundle.main.object(forInfoDictionaryKey: "Shell") as? [String: Any] ?? [:]
        let start = dict["StartURL"] as? String ?? ""
        startURL = URL(string: start) ?? URL(string: "about:blank")!
        hosts = (dict["Hosts"] as? [String] ?? []).map { $0.lowercased() }
        inAppHosts = (dict["InAppHosts"] as? [String] ?? []).map { $0.lowercased() }
        themeColor = ShellConfig.color(dict["ThemeColor"] as? String) ?? .systemBackground
        backgroundColor = ShellConfig.color(dict["BackgroundColor"] as? String) ?? .systemBackground
        lightStatusBar = dict["LightStatusBar"] as? Bool ?? false
        pullToRefresh = dict["PullToRefresh"] as? Bool ?? true
        backgroundAudio = dict["BackgroundAudio"] as? Bool ?? false
        appleSignIn = dict["AppleSignIn"] as? Bool ?? false
        googleClientID = dict["GoogleClientID"] as? String ?? ""
        scriptConfigJSON = dict["ScriptConfig"] as? String ?? "{}"
    }

    func isAppHost(_ host: String?) -> Bool {
        guard let host = host?.lowercased() else { return false }
        return hosts.contains(host)
    }

    func staysInApp(_ host: String?) -> Bool {
        guard let host = host?.lowercased() else { return false }
        return hosts.contains(host) || inAppHosts.contains(host)
    }

    private static func color(_ hex: String?) -> UIColor? {
        guard var value = hex?.trimmingCharacters(in: .whitespacesAndNewlines) else { return nil }
        if value.hasPrefix("#") { value.removeFirst() }
        guard value.count == 6, let rgb = UInt32(value, radix: 16) else { return nil }
        return UIColor(
            red: CGFloat((rgb >> 16) & 0xFF) / 255,
            green: CGFloat((rgb >> 8) & 0xFF) / 255,
            blue: CGFloat(rgb & 0xFF) / 255,
            alpha: 1
        )
    }
}

// MARK: - Container: theme-coloured status bar strip, web view inside the safe area

public final class ShellContainerViewController: UIViewController {
    private let shell = ShellViewController()

    public override func viewDidLoad() {
        super.viewDidLoad()
        let config = ShellConfig.shared
        view.backgroundColor = config.backgroundColor

        let statusStrip = UIView()
        statusStrip.backgroundColor = config.themeColor
        statusStrip.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(statusStrip)

        addChild(shell)
        guard let web = shell.view else { return }
        web.translatesAutoresizingMaskIntoConstraints = false
        view.addSubview(web)

        let safe = view.safeAreaLayoutGuide
        NSLayoutConstraint.activate([
            statusStrip.topAnchor.constraint(equalTo: view.topAnchor),
            statusStrip.leadingAnchor.constraint(equalTo: view.leadingAnchor),
            statusStrip.trailingAnchor.constraint(equalTo: view.trailingAnchor),
            statusStrip.bottomAnchor.constraint(equalTo: safe.topAnchor),
            web.topAnchor.constraint(equalTo: safe.topAnchor),
            web.leadingAnchor.constraint(equalTo: safe.leadingAnchor),
            web.trailingAnchor.constraint(equalTo: safe.trailingAnchor),
            web.bottomAnchor.constraint(equalTo: safe.bottomAnchor)
        ])
        shell.didMove(toParent: self)
    }
}

// MARK: - The Capacitor web view controller

final class ShellViewController: CAPBridgeViewController {
    private var loadingObservation: NSKeyValueObservation?
    private var refreshControl: UIRefreshControl?

    /// Pages turn pull-to-refresh off while a drag belongs to them (dialogs, sliders, reorder handles).
    func setPullToRefresh(enabled: Bool) {
        guard let refreshControl, let scrollView = webView?.scrollView else { return }
        if enabled {
            if scrollView.refreshControl == nil { scrollView.refreshControl = refreshControl }
        } else if !refreshControl.isRefreshing {
            scrollView.refreshControl = nil
        }
        scrollView.bounces = enabled
    }

    override func capacitorDidLoad() {
        let config = ShellConfig.shared
        bridge?.registerPluginInstance(ShellPlugin())

        guard let webView = webView else { return }
        webView.allowsBackForwardNavigationGestures = true
        webView.scrollView.contentInsetAdjustmentBehavior = .never

        // The shell script gives the site share, haptics and push without it bundling any native code.
        if let scriptURL = Bundle.main.url(forResource: "shell", withExtension: "js", subdirectory: "public"),
           let script = try? String(contentsOf: scriptURL, encoding: .utf8) {
            #if DEBUG
            let apsEnvironment = "development"
            #else
            let apsEnvironment = "production"
            #endif
            let source = """
            window.__APP_SHELL_CONFIG__ = \(config.scriptConfigJSON);
            window.__APP_SHELL_CONFIG__.apsEnvironment = "\(apsEnvironment)";
            \(script)
            """
            webView.configuration.userContentController.addUserScript(
                WKUserScript(source: source, injectionTime: .atDocumentStart, forMainFrameOnly: true)
            )
        }

        if config.pullToRefresh {
            let refresh = UIRefreshControl()
            refresh.tintColor = config.lightStatusBar ? .white : .darkGray
            refresh.addTarget(self, action: #selector(handleRefresh(_:)), for: .valueChanged)
            webView.scrollView.bounces = true
            webView.scrollView.alwaysBounceVertical = true
            webView.scrollView.refreshControl = refresh
            refreshControl = refresh
            loadingObservation = webView.observe(\.isLoading, options: [.new]) { _, change in
                if change.newValue == false {
                    DispatchQueue.main.async { refresh.endRefreshing() }
                }
            }
        }
    }

    @objc private func handleRefresh(_ sender: UIRefreshControl) {
        UIImpactFeedbackGenerator(style: .medium).impactOccurred()
        guard let webView = webView else {
            sender.endRefreshing()
            return
        }
        // On the bundled offline screen a refresh means "try the site again".
        if let scheme = webView.url?.scheme?.lowercased(), scheme == "http" || scheme == "https" {
            webView.reload()
        } else {
            webView.load(URLRequest(url: ShellConfig.shared.startURL))
        }
        DispatchQueue.main.asyncAfter(deadline: .now() + 10) { sender.endRefreshing() }
    }
}

// MARK: - Navigation rules and universal links

@objc(ShellPlugin)
final class ShellPlugin: CAPPlugin, CAPBridgedPlugin, ASWebAuthenticationPresentationContextProviding {
    let identifier = "ShellPlugin"
    let jsName = "Shell"
    let pluginMethods: [CAPPluginMethod] = [
        CAPPluginMethod(name: "openExternal", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "setPullToRefresh", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "signInWithApple", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "signInWithGoogle", returnType: CAPPluginReturnPromise),
        CAPPluginMethod(name: "webAuth", returnType: CAPPluginReturnPromise)
    ]

    private var linkObserver: NSObjectProtocol?
    private var appleSignIn: AppleSignIn?
    private var googleSession: ASWebAuthenticationSession?

    override func load() {
        linkObserver = NotificationCenter.default.addObserver(
            forName: .capacitorOpenUniversalLink, object: nil, queue: .main
        ) { [weak self] notification in
            guard let payload = notification.object as? [String: Any], let url = payload["url"] as? URL else { return }
            self?.openInApp(url)
        }
    }

    deinit {
        if let linkObserver {
            NotificationCenter.default.removeObserver(linkObserver)
        }
    }

    @objc func openExternal(_ call: CAPPluginCall) {
        guard let value = call.getString("url"), let url = URL(string: value) else {
            call.reject("A url is required")
            return
        }
        DispatchQueue.main.async {
            self.route(url)
            call.resolve()
        }
    }

    @objc func setPullToRefresh(_ call: CAPPluginCall) {
        let enabled = call.getBool("enabled", true)
        DispatchQueue.main.async {
            (self.bridge?.viewController as? ShellViewController)?.setPullToRefresh(enabled: enabled)
            call.resolve()
        }
    }

    // Shows the system Sign in with Apple sheet and hands the identity token back to the page.
    // The page passes the SHA-256 of a nonce it keeps, so its auth backend can verify the token.
    @objc func signInWithApple(_ call: CAPPluginCall) {
        guard ShellConfig.shared.appleSignIn else {
            call.reject("Sign in with Apple is not available in this app")
            return
        }
        guard let nonce = call.getString("nonce"), !nonce.isEmpty else {
            call.reject("A nonce is required")
            return
        }
        DispatchQueue.main.async {
            let request = ASAuthorizationAppleIDProvider().createRequest()
            request.requestedScopes = [.fullName, .email]
            request.nonce = nonce
            let flow = AppleSignIn(call: call, window: self.bridge?.viewController?.view.window) { [weak self] in
                self?.appleSignIn = nil
            }
            self.appleSignIn = flow
            let controller = ASAuthorizationController(authorizationRequests: [request])
            controller.delegate = flow
            controller.presentationContextProvider = flow
            controller.performRequests()
        }
    }

    // Google does not allow its sign-in page inside an app's web view, so the app opens it in the
    // system sign-in sheet (authorization code with PKCE, for the app's own iOS client ID) and hands
    // Google's identity token back to the page.
    @objc func signInWithGoogle(_ call: CAPPluginCall) {
        let clientID = ShellConfig.shared.googleClientID
        let suffix = ".apps.googleusercontent.com"
        guard clientID.hasSuffix(suffix) else {
            call.reject("Google sign-in is not available in this app")
            return
        }
        let scheme = "com.googleusercontent.apps." + String(clientID.dropLast(suffix.count))
        let redirect = scheme + ":/oauth2redirect"
        let verifier = ShellPlugin.randomToken()
        let state = ShellPlugin.randomToken()
        let challenge = ShellPlugin.base64URL(Data(SHA256.hash(data: Data(verifier.utf8))))
        var components = URLComponents(string: "https://accounts.google.com/o/oauth2/v2/auth")!
        components.queryItems = [
            URLQueryItem(name: "client_id", value: clientID),
            URLQueryItem(name: "redirect_uri", value: redirect),
            URLQueryItem(name: "response_type", value: "code"),
            URLQueryItem(name: "scope", value: "openid email profile"),
            URLQueryItem(name: "code_challenge", value: challenge),
            URLQueryItem(name: "code_challenge_method", value: "S256"),
            URLQueryItem(name: "state", value: state)
        ]
        guard let url = components.url else {
            call.reject("Could not start Google sign-in")
            return
        }
        DispatchQueue.main.async {
            let session = ASWebAuthenticationSession(url: url, callbackURLScheme: scheme) { [weak self] callback, error in
                self?.googleSession = nil
                if let failure = error as? ASWebAuthenticationSessionError, failure.code == .canceledLogin {
                    call.reject("Google sign-in was cancelled", "CANCELED")
                    return
                }
                let items = callback.flatMap { URLComponents(url: $0, resolvingAgainstBaseURL: false)?.queryItems } ?? []
                let value = { (name: String) in items.first(where: { $0.name == name })?.value }
                guard error == nil, value("state") == state, let code = value("code") else {
                    call.reject(error?.localizedDescription ?? "Google sign-in did not finish")
                    return
                }
                ShellPlugin.exchangeGoogleCode(code, clientID: clientID, redirect: redirect, verifier: verifier, call: call)
            }
            session.presentationContextProvider = self
            self.googleSession = session
            if !session.start() {
                self.googleSession = nil
                call.reject("Could not start Google sign-in")
            }
        }
    }

    // Runs a sign-in page of the app's own site in the system sign-in sheet, for sites whose server
    // does the provider sign-in itself. The site finishes by redirecting to <bundle id>://..., and
    // that address is handed back to the page.
    @objc func webAuth(_ call: CAPPluginCall) {
        guard let value = call.getString("url"), let url = URL(string: value), url.scheme == "https",
              ShellConfig.shared.isAppHost(url.host), let scheme = Bundle.main.bundleIdentifier else {
            call.reject("A sign-in address on this app's own site is required")
            return
        }
        DispatchQueue.main.async {
            let session = ASWebAuthenticationSession(url: url, callbackURLScheme: scheme) { [weak self] callback, error in
                self?.googleSession = nil
                if let failure = error as? ASWebAuthenticationSessionError, failure.code == .canceledLogin {
                    call.reject("Sign-in was cancelled", "CANCELED")
                    return
                }
                guard let callback else {
                    call.reject(error?.localizedDescription ?? "Sign-in did not finish")
                    return
                }
                call.resolve(["url": callback.absoluteString])
            }
            session.presentationContextProvider = self
            self.googleSession = session
            if !session.start() {
                self.googleSession = nil
                call.reject("Could not start sign-in")
            }
        }
    }

    func presentationAnchor(for session: ASWebAuthenticationSession) -> ASPresentationAnchor {
        bridge?.viewController?.view.window ?? ASPresentationAnchor()
    }

    private static func exchangeGoogleCode(_ code: String, clientID: String, redirect: String, verifier: String, call: CAPPluginCall) {
        var request = URLRequest(url: URL(string: "https://oauth2.googleapis.com/token")!)
        request.httpMethod = "POST"
        request.setValue("application/x-www-form-urlencoded", forHTTPHeaderField: "Content-Type")
        var form = URLComponents()
        form.queryItems = [
            URLQueryItem(name: "grant_type", value: "authorization_code"),
            URLQueryItem(name: "code", value: code),
            URLQueryItem(name: "client_id", value: clientID),
            URLQueryItem(name: "redirect_uri", value: redirect),
            URLQueryItem(name: "code_verifier", value: verifier)
        ]
        request.httpBody = form.percentEncodedQuery?.data(using: .utf8)
        URLSession.shared.dataTask(with: request) { data, _, error in
            guard let data, let json = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
                  let token = json["id_token"] as? String else {
                call.reject(error?.localizedDescription ?? "Google did not return an identity token")
                return
            }
            var result: [String: Any] = ["idToken": token]
            if let access = json["access_token"] as? String { result["accessToken"] = access }
            call.resolve(result)
        }.resume()
    }

    private static func randomToken() -> String {
        var bytes = [UInt8](repeating: 0, count: 32)
        _ = SecRandomCopyBytes(kSecRandomDefault, bytes.count, &bytes)
        return base64URL(Data(bytes))
    }

    private static func base64URL(_ data: Data) -> String {
        data.base64EncodedString().replacingOccurrences(of: "+", with: "-").replacingOccurrences(of: "/", with: "_").replacingOccurrences(of: "=", with: "")
    }

    // Own host stays in the web view; every other web link opens in the system browser sheet.
    @objc override func shouldOverrideLoad(_ navigationAction: WKNavigationAction) -> NSNumber? {
        guard let url = navigationAction.request.url else { return nil }
        let isNewWindow = navigationAction.targetFrame == nil
        let isMainFrame = navigationAction.targetFrame?.isMainFrame == true
        guard isNewWindow || isMainFrame else { return nil }

        let scheme = url.scheme?.lowercased() ?? ""
        if scheme == "http" || scheme == "https" {
            if ShellConfig.shared.staysInApp(url.host) {
                if isNewWindow {
                    webView?.load(navigationAction.request)
                    return true
                }
                return nil
            }
            presentBrowser(url)
            return true
        }
        if ["capacitor", "about", "blob", "data", "file"].contains(scheme) {
            return nil
        }
        // mailto:, tel:, sms:, maps:, itms-apps: and the like belong to the system.
        UIApplication.shared.open(url, options: [:], completionHandler: nil)
        return true
    }

    private func route(_ url: URL) {
        let scheme = url.scheme?.lowercased() ?? ""
        if scheme == "http" || scheme == "https" {
            if ShellConfig.shared.staysInApp(url.host) {
                openInApp(url)
            } else {
                presentBrowser(url)
            }
        } else {
            UIApplication.shared.open(url, options: [:], completionHandler: nil)
        }
    }

    private func openInApp(_ url: URL) {
        guard ShellConfig.shared.isAppHost(url.host) else { return }
        webView?.load(URLRequest(url: url))
    }

    private func presentBrowser(_ url: URL) {
        guard let presenter = bridge?.viewController else { return }
        let browser = SFSafariViewController(url: url)
        browser.preferredControlTintColor = presenter.view.tintColor
        browser.dismissButtonStyle = .close
        (presenter.presentedViewController ?? presenter).present(browser, animated: true)
    }
}

/// One Sign in with Apple request: keeps the plugin call until the system sheet finishes.
final class AppleSignIn: NSObject, ASAuthorizationControllerDelegate, ASAuthorizationControllerPresentationContextProviding {
    private let call: CAPPluginCall
    private weak var window: UIWindow?
    private let finished: () -> Void

    init(call: CAPPluginCall, window: UIWindow?, finished: @escaping () -> Void) {
        self.call = call
        self.window = window
        self.finished = finished
    }

    func presentationAnchor(for controller: ASAuthorizationController) -> ASPresentationAnchor {
        window ?? ASPresentationAnchor()
    }

    func authorizationController(controller: ASAuthorizationController, didCompleteWithAuthorization authorization: ASAuthorization) {
        defer { finished() }
        guard let credential = authorization.credential as? ASAuthorizationAppleIDCredential,
              let tokenData = credential.identityToken,
              let token = String(data: tokenData, encoding: .utf8) else {
            call.reject("Apple did not return an identity token")
            return
        }
        var result: [String: Any] = ["identityToken": token, "user": credential.user]
        if let codeData = credential.authorizationCode, let code = String(data: codeData, encoding: .utf8) {
            result["authorizationCode"] = code
        }
        if let components = credential.fullName {
            let name = PersonNameComponentsFormatter().string(from: components)
            if !name.isEmpty { result["name"] = name }
        }
        if let email = credential.email { result["email"] = email }
        call.resolve(result)
    }

    func authorizationController(controller: ASAuthorizationController, didCompleteWithError error: Error) {
        defer { finished() }
        if let failure = error as? ASAuthorizationError, failure.code == .canceled {
            call.reject("Sign in with Apple was cancelled", "CANCELED")
        } else {
            call.reject(error.localizedDescription)
        }
    }
}

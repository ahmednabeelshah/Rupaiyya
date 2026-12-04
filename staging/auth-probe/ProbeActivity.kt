package app.rupaiyya.authprobe

import android.app.Activity
import android.os.Bundle
import android.text.InputType
import android.view.WindowManager
import android.view.View
import android.widget.*
import com.google.firebase.FirebaseApp
import com.google.firebase.FirebaseOptions
import com.google.firebase.auth.FirebaseAuth
import kotlinx.coroutines.*
import kotlinx.coroutines.tasks.await
import okhttp3.OkHttpClient
import okhttp3.Request
import org.json.JSONObject
import java.util.concurrent.TimeUnit

class ProbeActivity : Activity() {
    private val scope=CoroutineScope(SupervisorJob()+Dispatchers.Main)
    private lateinit var auth: FirebaseAuth
    private val http=OkHttpClient.Builder()
        .followRedirects(false).followSslRedirects(false)
        .connectTimeout(15,TimeUnit.SECONDS).readTimeout(15,TimeUnit.SECONDS)
        .build()
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.addFlags(WindowManager.LayoutParams.FLAG_SECURE)
        val options=FirebaseOptions.Builder()
            .setProjectId(getString(R.string.firebase_project))
            .setApplicationId(getString(R.string.firebase_app))
            .setApiKey(getString(R.string.firebase_api_key)).build()
        val app=FirebaseApp.initializeApp(this,options,"rupaiyya-auth-probe")
        auth=FirebaseAuth.getInstance(app)
        auth.signOut()
        val root=LinearLayout(this).apply {
            orientation=LinearLayout.VERTICAL
            val pad=(24*resources.displayMetrics.density).toInt()
            setPadding(pad,pad,pad,pad)
        }
        val title=TextView(this).apply { text="Rupaiyya · Login Test"; textSize=24f }
        val intro=TextView(this).apply {
            text="Staging only. Use your existing email/password account. No trades, balances or account settings are accessed."
            textSize=16f
        }
        val email=EditText(this).apply {
            hint="Existing account email"; inputType=InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_EMAIL_ADDRESS
            isSingleLine=true; isSaveEnabled=false
        }
        val password=EditText(this).apply {
            hint="Existing account password"; inputType=InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_PASSWORD
            isSingleLine=true; isSaveEnabled=false; importantForAutofill=View.IMPORTANT_FOR_AUTOFILL_NO
        }
        val button=Button(this).apply { text="Test login securely" }
        val status=TextView(this).apply { text="Ready"; textSize=17f }
        listOf(title,intro,email,password,button,status).forEach { root.addView(it) }
        setContentView(root)
        button.setOnClickListener {
            val address=email.text.toString().trim()
            val secret=password.text.toString()
            password.text.clear()
            if(address.isBlank()||secret.isBlank()) { status.text="Enter email and password."; return@setOnClickListener }
            button.isEnabled=false
            status.text="Checking Firebase sign-in..."
            scope.launch {
                var stage="Firebase sign-in"
                try {
                    val user=auth.signInWithEmailAndPassword(address,secret).await().user
                        ?: error("No session")
                    stage="Firebase ID token"
                    val token=user.getIdToken(false).await().token ?: error("No token")
                    stage="Supabase verification"
                    status.text="Firebase signed in. Verifying with Supabase..."
                    val result=withContext(Dispatchers.IO){
                        val req=Request.Builder()
                            .url("https://tzdttlynhakorlvremwt.supabase.co/functions/v1/firebase-auth-probe")
                            .header("Authorization","Bearer "+token).get().build()
                        http.newCall(req).execute().use { response ->
                            val body=response.body?.string().orEmpty()
                            response.isSuccessful && JSONObject(body).optBoolean("authenticated",false) &&
                                JSONObject(body).optString("scope")=="staging_probe_only"
                        }
                    }
                    status.text=if(result) "PASS — Firebase login verified by Supabase. Your main app was not modified."
                    else "FAIL — Supabase rejected the login token. No app data changed."
                } catch(e: CancellationException){ throw e }
                catch(e: Exception){ status.text="FAIL — $stage. Check your existing login and connection. No account data changed." }
                finally { auth.signOut();button.isEnabled=true }
            }
        }
    }
    override fun onDestroy() {
        scope.cancel()
        if(::auth.isInitialized) auth.signOut()
        super.onDestroy()
    }
}

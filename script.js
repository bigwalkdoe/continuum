(function () {
  "use strict";

  document.documentElement.classList.add("js");

  var navToggle = document.querySelector(".nav-toggle");
  var siteNav = document.getElementById("site-nav");
  var navBackdrop = document.getElementById("nav-backdrop");

  if (navToggle && siteNav) {
    function setNavOpen(open) {
      siteNav.classList.toggle("is-open", open);
      if (navBackdrop) {
        navBackdrop.classList.toggle("is-visible", open);
      }
      navToggle.setAttribute("aria-expanded", String(open));
    }

    navToggle.addEventListener("click", function () {
      var isOpen = !siteNav.classList.contains("is-open");
      setNavOpen(isOpen);
    });

    if (navBackdrop) {
      navBackdrop.addEventListener("click", function () {
        setNavOpen(false);
      });
    }

    siteNav.addEventListener("click", function (event) {
      if (event.target.closest("a")) {
        setNavOpen(false);
      }
    });

    document.addEventListener("click", function (event) {
      if (!siteNav.classList.contains("is-open")) {
        return;
      }
      if (siteNav.contains(event.target) || navToggle.contains(event.target)) {
        return;
      }
      setNavOpen(false);
    });

    document.addEventListener("keydown", function (event) {
      if (event.key === "Escape" && siteNav.classList.contains("is-open")) {
        setNavOpen(false);
        navToggle.focus();
      }
    });

    var mobileNavQuery = window.matchMedia("(max-width: 860px)");
    function handleMobileNavChange(event) {
      if (!event.matches) {
        setNavOpen(false);
      }
    }
    if (typeof mobileNavQuery.addEventListener === "function") {
      mobileNavQuery.addEventListener("change", handleMobileNavChange);
    } else if (typeof mobileNavQuery.addListener === "function") {
      mobileNavQuery.addListener(handleMobileNavChange);
    }
  }

  var status = document.getElementById("copy-status");
  var copyButtons = document.querySelectorAll("[data-copy-target]");

  function copyText(text) {
    if (navigator.clipboard && window.isSecureContext) {
      return navigator.clipboard.writeText(text).then(function () {
        return true;
      }).catch(function () {
        return copyWithFallback(text);
      });
    }

    return Promise.resolve(copyWithFallback(text));
  }

  function copyWithFallback(text) {
    var textarea = document.createElement("textarea");
    textarea.value = text;
    textarea.setAttribute("readonly", "");
    textarea.style.position = "fixed";
    textarea.style.top = "-1000px";
    document.body.appendChild(textarea);
    textarea.select();

    var copied = false;
    try {
      copied = document.execCommand("copy");
    } catch (error) {
      copied = false;
    }

    document.body.removeChild(textarea);
    return copied;
  }

  copyButtons.forEach(function (button) {
    button.addEventListener("click", function () {
      var target = document.getElementById(button.getAttribute("data-copy-target"));

      if (!target) {
        return;
      }

      copyText(target.textContent).then(function (copied) {
        if (status) {
          status.textContent = copied
            ? "Copied to clipboard"
            : "Copy failed — select the code and copy manually";
        }
        button.textContent = copied ? "Copied" : "Copy failed";

        if (copied) {
          button.classList.add("copy-flash");
          window.setTimeout(function () {
            button.classList.remove("copy-flash");
          }, 600);
        }

        window.setTimeout(function () {
          button.textContent = "Copy";
        }, 2000);
      });
    });
  });

  /* Back to top button */

  var backToTop = document.getElementById("back-to-top");

  if (backToTop) {
    var visible = false;

    function updateBackToTop() {
      var isVisible = window.scrollY > 300;
      if (isVisible !== visible) {
        visible = isVisible;
        backToTop.classList.toggle("is-visible", visible);
      }
    }

    backToTop.addEventListener("click", function () {
      window.scrollTo({ top: 0, behavior: "smooth" });
    });

    window.addEventListener("scroll", updateBackToTop, { passive: true });
    updateBackToTop();
  }

  /* Scroll-based active section highlighting in nav */

  var navLinks = Array.prototype.slice.call(
    document.querySelectorAll(".site-nav a[href^='#']")
  );
  var sections = navLinks
    .map(function (link) {
      return document.getElementById(link.getAttribute("href").slice(1));
    })
    .filter(Boolean);

  if (sections.length && "IntersectionObserver" in window) {
    var observer = new IntersectionObserver(
      function (entries) {
        entries.forEach(function (entry) {
          var link = document.querySelector(
            ".site-nav a[href='#" + entry.target.id + "']"
          );
          if (!link) {
            return;
          }
          if (entry.isIntersecting) {
            navLinks.forEach(function (l) {
              l.classList.remove("is-active");
            });
            link.classList.add("is-active");
          }
        });
      },
      { rootMargin: "-20% 0% -60% 0%", threshold: 0 }
    );

    sections.forEach(function (section) {
      observer.observe(section);
    });
  }
})();

%global debug_package %{nil}

Name:           redborder-alarm-engine
Version:        %{?__version}%{!?__version:1.0.0}
Release:        %{?__release}%{!?__release:1}%{?dist}
Summary:        redBorder Alarm Engine microservice
License:        AGPLv3
URL:            https://github.com/redBorder/redborder-alarm-engine
Source0:        %{name}-%{version}.tar.gz

BuildRequires:  golang
Requires:       systemd
Requires(pre):  shadow-utils

%description
redborder-alarm-engine is a high-concurrency Go microservice designed to evaluate redBorder system alarms at scale.

%prep
%setup -qn %{name}-%{version}

%build
go build -ldflags "-X main.Version=%{version}" -o bin/%{name} .

%install
rm -rf %{buildroot}
mkdir -p %{buildroot}/usr/bin
mkdir -p %{buildroot}/etc/%{name}
mkdir -p %{buildroot}/usr/lib/systemd/system

install -p -m 755 bin/%{name} %{buildroot}/usr/bin/%{name}
install -p -m 644 config.yml.example %{buildroot}/etc/%{name}/config.yml
install -p -m 644 redborder-alarm-engine.service %{buildroot}/usr/lib/systemd/system/%{name}.service

%pre
getent group %{name} >/dev/null || groupadd -r %{name}
getent passwd %{name} >/dev/null || \
    useradd -r -g %{name} -d /etc/%{name} -s /sbin/nologin \
    -c "redBorder Alarm Engine daemon" %{name}
exit 0

%post
%systemd_post %{name}.service

%preun
%systemd_preun %{name}.service

%postun
%systemd_postun_with_restart %{name}.service

%files
/usr/bin/%{name}
/usr/lib/systemd/system/%{name}.service
%dir /etc/%{name}
%config(noreplace) /etc/%{name}/config.yml

%changelog
* Wed Aug 05 2026 David Vanhoucke <dvanhoucke@redborder.com> - 1.0.0-1
- Initial RPM packaging for redborder-alarm-engine
